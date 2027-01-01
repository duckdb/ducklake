#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_metadata_profile.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_variant_stats.hpp"
#include "duckdb/logging/logger.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_delete.hpp"
#include "common/ducklake_types.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "duckdb.hpp"
#include "duckdb/main/appender.hpp"
#include "metadata_manager/postgres_metadata_manager.hpp"
#include "metadata_manager/quack_metadata_manager.hpp"
#include "metadata_manager/rest_metadata_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/planner/filter/constant_filter_combiner.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

#include <numeric>

namespace duckdb {

DuckLakeMetadataManager::DuckLakeMetadataManager(DuckLakeTransaction &transaction) : transaction(transaction) {
}

DuckLakeMetadataManager::~DuckLakeMetadataManager() {
}

unordered_map<string /* name */, DuckLakeMetadataManager::create_t> DuckLakeMetadataManager::metadata_managers = {
    {"postgres", PostgresMetadataManager::Create},
    {"postgres_scanner", PostgresMetadataManager::Create},
    {"quack", QuackMetadataManager::Create},
    {"quack_scanner", QuackMetadataManager::Create},
    {"rest", RESTMetadataManager::Create}};

mutex DuckLakeMetadataManager::metadata_managers_lock;

// LCOV_EXCL_START
void DuckLakeMetadataManager::Register(const string &name, DuckLakeMetadataManager::create_t create) {
	lock_guard<mutex> lock(metadata_managers_lock);
	if (metadata_managers.find(name) != metadata_managers.end()) {
		throw InternalException("Metadata manager with name \"%s\" already exists!", name);
	}
	metadata_managers[name] = create;
}
// LCOV_EXCL_STOP

string DuckLakeMetadataManager::BuiltInManagerName(const string &name) {
	lock_guard<mutex> lock(metadata_managers_lock);
	for (const auto &entry : metadata_managers) {
		if (StringUtil::CIEquals(entry.first, name)) {
			return entry.first;
		}
	}
	return string();
}

bool DuckLakeMetadataManager::HasBuiltInManager(const string &name) {
	// profiles are looked up case-insensitively, so a profile must not shadow a manager in another case
	return !BuiltInManagerName(name).empty();
}

unique_ptr<DuckLakeMetadataManager> DuckLakeMetadataManager::Create(DuckLakeTransaction &transaction) {
	lock_guard<mutex> lock(metadata_managers_lock);
	auto &catalog = transaction.GetCatalog();
	auto catalog_type = catalog.MetadataType();
	auto metadata_manager_iter = metadata_managers.find(catalog_type);
	if (metadata_manager_iter != metadata_managers.end()) {
		auto create = metadata_manager_iter->second;
		return create(transaction);
	}
	return make_uniq<DuckLakeMetadataManager>(transaction);
}

const DuckLakeMetadataProfile &DuckLakeMetadataManager::GetMetadataProfile() const {
	return transaction.GetCatalog().MetadataProfile();
}

bool DuckLakeMetadataManager::IsReadCommitted(const Value &isolation_level) {
	return StringUtil::CIEquals(isolation_level.ToString(), "READ COMMITTED");
}

bool DuckLakeMetadataManager::ShowsConcurrentCommits() const {
	if (CommitsEachStatement()) {
		return true;
	}
	if (!transaction.GetCatalog().OnBranch()) {
		return false;
	}
	// an attach at a branch reads at the level of the attach that opened its metadata catalog
	return MetadataCatalogIsReadCommitted();
}

bool DuckLakeMetadataManager::MetadataCatalogIsReadCommitted() const {
	auto &context = *transaction.GetConnection().context;
	auto &metadata_catalog = Catalog::GetCatalog(context, transaction.GetCatalog().MetadataDatabaseName());
	auto isolation_level =
	    DuckLakeUtil::FindAttachOption(metadata_catalog.GetAttached().GetAttachOptions(), "isolation_level");
	return isolation_level && IsReadCommitted(*isolation_level);
}

bool DuckLakeMetadataManager::DroppedTablesStayReadable() const {
	return GetMetadataProfile().dropped_tables_stay_readable;
}

idx_t DuckLakeMetadataManager::MaxColumnCount() const {
	return GetMetadataProfile().max_column_count;
}

vector<string> DuckLakeMetadataManager::SystemColumnNames() const {
	return GetMetadataProfile().system_column_names;
}

string DuckLakeMetadataManager::TimestampTzColumnType() const {
	auto &profile = GetMetadataProfile();
	auto entry = profile.column_type_overrides.find(LogicalTypeId::TIMESTAMP_TZ);
	if (entry != profile.column_type_overrides.end()) {
		return entry->second;
	}
	// a catalog without the type stores it as text, like the tag table it creates
	return profile.natively_unsupported_types.count(LogicalTypeId::TIMESTAMP_TZ) ? "VARCHAR" : "TIMESTAMPTZ";
}

bool DuckLakeMetadataManager::IsRetryableCommitError(const string &message) const {
	auto rule = GetMetadataProfile().FindCommitErrorRule(message);
	return rule && rule->retryable;
}

bool DuckLakeMetadataManager::IsCatalogRejection(const string &message) const {
	return GetMetadataProfile().FindCommitErrorRule(message);
}

string DuckLakeMetadataManager::CommitErrorHint(const string &message) const {
	auto rule = GetMetadataProfile().FindCommitErrorRule(message);
	if (!rule) {
		return string();
	}
	auto &parameters = transaction.GetCatalog().MetadataParameters();
	for (auto &entry : rule->hint_unless_parameters) {
		auto parameter = parameters.find(entry.first);
		if (parameter != parameters.end() && StringUtil::CIEquals(parameter->second.ToString(), entry.second)) {
			return string();
		}
	}
	return rule->hint;
}

bool DuckLakeMetadataManager::ExecuteRetrialsServerSide() const {
	return transaction.GetCatalog().RetrialsServerSide();
}

bool DuckLakeMetadataManager::CanSkipSnapshotFetch(const TransactionChangeInformation &) const {
	return false;
}

// LCOV_EXCL_START
void DuckLakeMetadataManager::FlushChangesServerSide(ClientContext &, DuckLakeTransaction &, DuckLakeSnapshot,
                                                     const TransactionChangeInformation &,
                                                     const DuckLakeRetryConfig &) {
	// LCOV_EXCL_STOP
	throw InternalException("FlushChangesServerSide invoked on a metadata backend without server-side commit support");
}

bool DuckLakeMetadataManager::TypeIsNativelySupported(const LogicalType &type) {
	return !GetMetadataProfile().natively_unsupported_types.count(type.id());
}

bool DuckLakeMetadataManager::SupportsInlining(const LogicalType &type) {
	if (type.id() == LogicalTypeId::GEOMETRY) {
		return false;
	}
	if (type.id() == LogicalTypeId::VARIANT && !TypeIsNativelySupported(type) &&
	    !transaction.GetCatalog().SupportsV1_1Metadata()) {
		// Parquet VARIANT storage requires DuckLake 1.1
		return false;
	}
	return true;
}

bool DuckLakeMetadataManager::CanInlineValues(DataChunk &chunk) {
	return true;
}

bool DuckLakeInlinedColNames::ConflictsWith(const Identifier &name) const {
	return name == row_id || name == begin_snapshot || name == end_snapshot || (has_branch_id && name == branch_id) ||
	       name == "_ducklake_internal_snapshot_id" || name == "_ducklake_internal_row_id";
}

string DuckLakeMetadataManager::GetInliningObstacle(const Identifier &name, const LogicalType &type) {
	if (name.empty()) {
		// not every metadata database has an empty identifier
		return "a column has an empty name";
	}
	if (InlinedColNames().ConflictsWith(name)) {
		return StringUtil::Format("column %s has the name of an internal column of inlined data tables", name);
	}
	if (name.GetIdentifierName().size() > MaxIdentifierLength()) {
		return StringUtil::Format("the name of column %s is longer than %d bytes", name, MaxIdentifierLength());
	}
	for (auto &system_column : SystemColumnNames()) {
		if (name == system_column) {
			return StringUtil::Format("column %s has the name of a system column of the metadata database", name);
		}
	}
	if (TypeVisitor::Contains(type, [&](const LogicalType &t) { return !SupportsInlining(t); })) {
		return StringUtil::Format("column %s has type %s, which cannot be inlined", name, type);
	}
	return string();
}

bool DuckLakeMetadataManager::CanInlineColumn(const Identifier &name, const LogicalType &type) {
	return GetInliningObstacle(name, type).empty();
}

bool DuckLakeMetadataManager::InlinedTableFits(idx_t column_count) const {
	return column_count + DuckLakeInlinedColNames::COLUMN_COUNT <= MaxColumnCount();
}

string DuckLakeMetadataManager::GetInliningObstacle(const ColumnList &columns) {
	if (!InlinedTableFits(columns.LogicalColumnCount())) {
		return "it has more columns than an inlined data table can hold";
	}
	for (auto &col : columns.Logical()) {
		auto obstacle = GetInliningObstacle(col.Name(), col.Type());
		if (!obstacle.empty()) {
			return obstacle;
		}
	}
	return string();
}

bool DuckLakeMetadataManager::CanInlineColumns(const vector<DuckLakeColumnInfo> &columns) {
	if (!InlinedTableFits(columns.size())) {
		return false;
	}
	for (auto &col : columns) {
		if (!CanInlineColumn(col.name, DuckLakeTypes::FromColumnInfo(col))) {
			return false;
		}
	}
	return true;
}

FileSystem &DuckLakeMetadataManager::GetFileSystem() {
	return FileSystem::GetFileSystem(transaction.GetCatalog().GetDatabase());
}

static idx_t IdOf(idx_t id) {
	return id;
}

static idx_t IdOf(const DuckLakeFileForCleanup &file) {
	return file.id.index;
}

template <class T>
static idx_t IdOf(const T &entry) {
	return entry.index;
}

//! The ids of the entries, or the entries when they are ids, as a list
template <class C>
static string GenerateIDList(const C &entries, const string &separator = ", ") {
	return StringUtil::Join(entries, separator,
	                        [](const typename C::value_type &entry) { return to_string(IdOf(entry)); });
}

static DuckLakePath ReadPath(const QueryResultRow &row, idx_t col) {
	DuckLakePath path;
	path.path = row.GetValue<string>(col);
	path.path_is_relative = row.GetValue<bool>(col + 1);
	return path;
}

//! A schema or table without a stored path uses the path of its parent
static string ReadPathOrParent(const QueryResultRow &row, idx_t col, const string &parent_path,
                               const string &separator) {
	if (row.IsNull(col)) {
		return parent_path;
	}
	return DuckLakeMetadataManager::FromRelativePath(ReadPath(row, col), parent_path, separator);
}

string DuckLakeMetadataManager::ListAggregation(const vector<pair<string, string>> &fields, const string &order) {
	// DuckDB syntax: LIST({'key1': val1, 'key2': val2, ...})
	auto fields_part = StringUtil::Join(fields, fields.size(), ", ", [](const pair<string, string> &entry) {
		return "'" + entry.first + "': " + entry.second;
	});
	auto order_part = order.empty() ? string() : " ORDER BY " + order;
	return "LIST({" + fields_part + "}" + order_part + ")";
}

unique_ptr<QueryResult> DuckLakeMetadataManager::AttachMetadata(const string &attach_query) {
	auto query = attach_query;
	SubstituteCatalogPlaceholders(query);
	return transaction.ExecuteRaw(query);
}

string DuckLakeMetadataManager::MetadataExistsQuery() const {
	return "SELECT NULL FROM {METADATA_CATALOG}.ducklake_metadata LIMIT 1";
}

bool DuckLakeMetadataManager::MetadataExists() {
	auto query = MetadataExistsQuery();
	auto result = Query(query);
	if (result->HasError()) {
		auto &error_obj = result->GetErrorObject();
		if (error_obj.Type() == ExceptionType::CATALOG) {
			// Catalog/schema/table missing means we are attaching a fresh DuckLake.
			return false;
		}
		error_obj.Throw("Failed to probe DuckLake metadata: ");
	}
	return true;
}

void DuckLakeMetadataManager::InitializeDuckLake(bool has_explicit_schema, DuckLakeEncryption encryption) {
	string initialize_query;
	if (has_explicit_schema) {
		// if the schema is user provided create it
		initialize_query += "CREATE SCHEMA IF NOT EXISTS {METADATA_CATALOG};\n";
	}
	initialize_query += GetCreateTableStatements();

	// insert initial data
	auto &ducklake_catalog = transaction.GetCatalog();
	auto &base_data_path = ducklake_catalog.DataPath();
	string data_path = StorePath(base_data_path);
	string encryption_str = DuckLakeUtil::BoolLiteral(encryption == DuckLakeEncryption::ENCRYPTED);
	string initial_schema_uuid = transaction.GenerateUUID();
	if (ducklake_catalog.SupportsBranching()) {
		// the seed rows name their branch, a backend may drop the default of the column
		initialize_query += R"(
INSERT INTO {METADATA_CATALOG}.ducklake_snapshot (snapshot_id, snapshot_time, schema_version, next_catalog_id,
	next_file_id, branch_id) VALUES (0, NOW(), 0, 1, 0, 0);
INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes (snapshot_id, changes_made, author, commit_message,
	commit_extra_info, branch_id) VALUES (0, 'created_schema:"main"', NULL, NULL, NULL, 0);
INSERT INTO {METADATA_CATALOG}.ducklake_id_counter (next_catalog_id, next_file_id) VALUES (1, 0);)";
	} else {
		initialize_query += R"(
INSERT INTO {METADATA_CATALOG}.ducklake_snapshot VALUES (0, NOW(), 0, 1, 0);
INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes VALUES (0, 'created_schema:"main"',  NULL, NULL, NULL);)";
	}
	initialize_query +=
	    StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_metadata (key, value) VALUES ('version', '%s'), ('created_by', 'DuckDB %s'),
	('data_path', %s), ('encrypted', '%s');)",
	                       GetVersionString(), DuckDB::SourceID(), SQLString(data_path), encryption_str);
	// the schema row of 2.0 names its branch and has no end column, an end would be a companion row
	initialize_query += StringUtil::Format(ducklake_catalog.SupportsRowVisibility() ? R"(
INSERT INTO {METADATA_CATALOG}.ducklake_schema (schema_id, schema_uuid, begin_snapshot, schema_name, path,
	path_is_relative, branch_id) VALUES (0, '%s'::UUID, 0, 'main', 'main/', true, 0);
	)"
	                                                                                : R"(
INSERT INTO {METADATA_CATALOG}.ducklake_schema (schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative) VALUES (0, '%s'::UUID, 0, NULL, 'main', 'main/', true);
	)",
	                                       initial_schema_uuid);
	auto result = Execute(initialize_query);
	result->ThrowIfError("Failed to initialize DuckLake: ");
}

string DuckLakeMetadataManager::GetSnapshotTableStatement() {
	if (transaction.GetCatalog().SupportsBranching()) {
		return "CREATE TABLE {METADATA_CATALOG}.ducklake_snapshot(" + BranchedSnapshotTableColumns() + ");";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_snapshot(snapshot_id BIGINT PRIMARY KEY, "
	       "snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, next_file_id BIGINT);";
}

string DuckLakeMetadataManager::GetFilesScheduledForDeletionTableStatement() {
	if (transaction.GetCatalog().SchedulesFileSizes()) {
		return "CREATE TABLE {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion(data_file_id BIGINT, path "
		       "VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ, file_size_bytes BIGINT);";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion(data_file_id BIGINT, path VARCHAR, "
	       "path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ);";
}

string DuckLakeMetadataManager::GetSnapshotChangesTableStatement() {
	if (transaction.GetCatalog().SupportsBranching()) {
		return "CREATE TABLE {METADATA_CATALOG}.ducklake_snapshot_changes(" + BranchedSnapshotChangesTableColumns() +
		       ");";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_snapshot_changes(snapshot_id BIGINT PRIMARY KEY, "
	       "changes_made VARCHAR, author VARCHAR, commit_message VARCHAR, commit_extra_info VARCHAR);";
}

string DuckLakeMetadataManager::GetColumnMappingTableStatement() {
	if (transaction.GetCatalog().SupportsColumnMappingKey()) {
		return "CREATE TABLE {METADATA_CATALOG}.ducklake_column_mapping(" + KeyedColumnMappingTableColumns() + ");";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_column_mapping(mapping_id BIGINT, table_id BIGINT, type VARCHAR);";
}

string DuckLakeMetadataManager::KeyedColumnMappingTableColumns() {
	return "mapping_id BIGINT PRIMARY KEY, table_id BIGINT, type VARCHAR";
}

string DuckLakeMetadataManager::BranchedSnapshotTableColumns() {
	// branch_id comes last so the readers of the 1.x columns keep their positions
	return "snapshot_id BIGINT, snapshot_time TIMESTAMPTZ, schema_version BIGINT, next_catalog_id BIGINT, "
	       "next_file_id BIGINT, branch_id BIGINT DEFAULT 0, PRIMARY KEY(branch_id, snapshot_id)";
}

string DuckLakeMetadataManager::BranchedSnapshotChangesTableColumns() {
	return "snapshot_id BIGINT, changes_made VARCHAR, author VARCHAR, commit_message VARCHAR, "
	       "commit_extra_info VARCHAR, branch_id BIGINT DEFAULT 0, PRIMARY KEY(branch_id, snapshot_id)";
}

string DuckLakeMetadataManager::RowTableStatement(const string &kind, string columns) const {
	if (transaction.GetCatalog().SupportsRowVisibility()) {
		columns += ", branch_id BIGINT DEFAULT 0";
	} else {
		columns = StringUtil::Replace(columns, "begin_snapshot BIGINT", "begin_snapshot BIGINT, end_snapshot BIGINT");
	}
	return "CREATE TABLE {METADATA_CATALOG}." + RowTableName(kind) + "(" + columns + ");";
}

string DuckLakeMetadataManager::GetSchemaTableStatement() {
	string columns = "schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, schema_name VARCHAR, "
	                 "path VARCHAR, path_is_relative BOOLEAN";
	if (transaction.GetCatalog().SupportsV1_1Metadata()) {
		columns += ", parent_schema_id BIGINT";
	}
	return RowTableStatement("schema", columns);
}

string DuckLakeMetadataManager::GetTableTableStatement() {
	return RowTableStatement("table", "table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, schema_id BIGINT, "
	                                  "table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN");
}

string DuckLakeMetadataManager::GetViewTableStatement() {
	return RowTableStatement("view", "view_id BIGINT, view_uuid UUID, begin_snapshot BIGINT, schema_id BIGINT, "
	                                 "view_name VARCHAR, dialect VARCHAR, sql VARCHAR, column_aliases VARCHAR");
}

string DuckLakeMetadataManager::GetColumnTableStatement() {
	return RowTableStatement("column",
	                         "column_id BIGINT, begin_snapshot BIGINT, table_id BIGINT, column_order BIGINT, "
	                         "column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value "
	                         "VARCHAR, nulls_allowed BOOLEAN, parent_column BIGINT, default_value_type VARCHAR, "
	                         "default_value_dialect VARCHAR");
}

string DuckLakeMetadataManager::GetPartitionInfoTableStatement() {
	return RowTableStatement("partition", "partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT");
}

string DuckLakeMetadataManager::GetSortInfoTableStatement() {
	return RowTableStatement("sort", "sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT");
}

string DuckLakeMetadataManager::GetMacroTableStatement() {
	return RowTableStatement("macro", "schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT");
}

string DuckLakeMetadataManager::GetSchemaVersionsTableStatement() {
	string columns = "begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT";
	if (transaction.GetCatalog().SupportsBranching()) {
		// branch_id is the branch whose snapshot begin_snapshot is
		columns += ", branch_id BIGINT DEFAULT 0";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_schema_versions(" + columns + ");";
}

string DuckLakeMetadataManager::GetInlinedDataTablesTableStatement() {
	string columns = "table_id BIGINT, table_name VARCHAR, schema_version BIGINT";
	if (transaction.GetCatalog().SupportsBranching()) {
		// branch_id is the branch that registered the inlined data table, begin_snapshot its snapshot
		columns += ", begin_snapshot BIGINT, branch_id BIGINT DEFAULT 0";
	}
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_inlined_data_tables(" + columns + ");";
}

string DuckLakeMetadataManager::GetTagTableStatement() {
	return RowTableStatement("tag", "object_id BIGINT, begin_snapshot BIGINT, key VARCHAR, value VARCHAR");
}

string DuckLakeMetadataManager::GetColumnTagTableStatement() {
	return RowTableStatement("column_tag",
	                         "table_id BIGINT, column_id BIGINT, begin_snapshot BIGINT, key VARCHAR, value VARCHAR");
}

string DuckLakeMetadataManager::GetViewColumnTagTableStatement() {
	return RowTableStatement("view_column_tag", "view_id BIGINT, column_name VARCHAR, begin_snapshot BIGINT, key "
	                                            "VARCHAR, value VARCHAR");
}

const vector<DuckLakeMetadataManager::RowVisibilityKind> &DuckLakeMetadataManager::RowVisibilityKinds() {
	static const vector<RowVisibilityKind> KINDS = {{"schema", {"schema_id"}},
	                                                {"table", {"table_id"}},
	                                                {"view", {"view_id"}},
	                                                {"column", {"table_id", "column_id"}},
	                                                {"partition", {"partition_id"}},
	                                                {"sort", {"sort_id"}},
	                                                {"macro", {"macro_id"}},
	                                                {"tag", {"object_id", "key"}},
	                                                {"column_tag", {"table_id", "column_id", "key"}},
	                                                {"view_column_tag", {"view_id", "column_name", "key"}},
	                                                {"snapshot_tag", {"tag_name"}}};
	return KINDS;
}

const DuckLakeMetadataManager::RowVisibilityKind &DuckLakeMetadataManager::RowKind(const string &kind) {
	for (auto &entry : RowVisibilityKinds()) {
		if (entry.kind == kind) {
			return entry;
		}
	}
	throw InternalException("Unknown DuckLake row visibility kind %s", kind);
}

[[noreturn]] static void ThrowUnreadableInlinedTableName(const Identifier &inlined_table_name) {
	throw InvalidInputException("inlined data table %s is not named like DuckDB's, this build reads "
	                            "ducklake_inlined_data_<table>_<version> only",
	                            inlined_table_name.GetIdentifierName());
}

idx_t DuckLakeMetadataManager::InlinedTableId(const Identifier &inlined_table_name) {
	idx_t schema_version;
	optional_idx branch_id;
	auto table_id = DuckLakeMetadataManager::ParseInlinedTableName(inlined_table_name.GetIdentifierName(),
	                                                               schema_version, branch_id);
	if (!table_id.IsValid()) {
		ThrowUnreadableInlinedTableName(inlined_table_name);
	}
	return table_id.GetIndex();
}

static DuckLakeMetadataManager::RowVisibilityKind InlinedCompanionKind() {
	DuckLakeMetadataManager::RowVisibilityKind kind {"inlined_data", {"table_id", "row_id"}};
	kind.key_leads = true;
	return kind;
}

DuckLakeMetadataManager::RowVisibilityKind
DuckLakeMetadataManager::InlinedRowKind(const Identifier &inlined_table_name,
                                        const DuckLakeInlinedColNames &col_names) {
	// the table id is a constant of every statement of a payload, whose columns carry the reserved prefix
	auto kind = InlinedCompanionKind();
	kind.row_table = inlined_table_name.GetIdentifierName();
	kind.key_literals = {to_string(InlinedTableId(inlined_table_name)), ""};
	kind.payload_key_columns = {"", col_names.row_id.GetIdentifierName()};
	kind.branch_column = col_names.branch_id.GetIdentifierName();
	kind.begin_column = col_names.begin_snapshot.GetIdentifierName();
	kind.end_column = col_names.end_snapshot.GetIdentifierName();
	return kind;
}

string DuckLakeMetadataManager::RowTableName(const string &kind) {
	if (kind == "partition" || kind == "sort") {
		return "ducklake_" + kind + "_info";
	}
	return "ducklake_" + kind;
}

string DuckLakeMetadataManager::RowTableName(const RowVisibilityKind &kind) {
	return kind.row_table.empty() ? RowTableName(kind.kind) : kind.row_table;
}

string DuckLakeMetadataManager::RowVisibilityTableName(const string &kind) {
	return "ducklake_" + kind + "_visibility";
}

//! The name a companion is created under while the step runs, the rename into place is the last statement of a kind
static string PendingRowVisibilityTableName(const string &kind) {
	return DuckLakeMetadataManager::RowVisibilityTableName(kind) + "_pending";
}

//! The name the end column carries from the fence until the backfill drops it
static string FencedEndColumn() {
	return "end_snapshot_old";
}

string DuckLakeMetadataManager::RowKeyType(const string &key) {
	if (key == "key" || key == "column_name" || key == "tag_name") {
		return "VARCHAR";
	}
	return "BIGINT";
}

//! The key column of an alias, collated byte for byte when the key is text like the tag writers match it
static string KeyColumn(const string &alias, const string &key) {
	auto qualified = alias + "." + key;
	if (DuckLakeMetadataManager::RowKeyType(key) == "VARCHAR") {
		return DuckLakeUtil::WithBinaryCollation(qualified);
	}
	return qualified;
}

//! The key column at the index as the row alias reads it, the literal of a constant key
static string KeyValue(const DuckLakeMetadataManager::RowVisibilityKind &kind, idx_t i, const string &row_alias) {
	if (i < kind.key_literals.size() && !kind.key_literals[i].empty()) {
		return kind.key_literals[i];
	}
	if (i < kind.payload_key_columns.size() && !kind.payload_key_columns[i].empty()) {
		return row_alias + "." + kind.payload_key_columns[i];
	}
	return KeyColumn(row_alias, kind.key_columns[i]);
}

//! Matches the key columns of the end alias with those of the row alias
static string KeyMatches(const DuckLakeMetadataManager::RowVisibilityKind &kind, const string &end_alias,
                         const string &row_alias) {
	vector<string> matches;
	for (idx_t i = 0; i < kind.key_columns.size(); i++) {
		matches.push_back(KeyColumn(end_alias, kind.key_columns[i]) + " = " + KeyValue(kind, i, row_alias));
	}
	return StringUtil::Join(matches, " AND ");
}

//! The chain predicate over the rows of the prefix as one conjunct, a chain of several segments is parenthesized
static string ChainConjunct(const DuckLakeBranchChain &chain, const string &prefix, const string &snapshot_column,
                            const string &branch_column = "branch_id") {
	auto predicate = chain.Predicate(prefix, snapshot_column, branch_column);
	return chain.Segments().size() > 1 ? "(" + predicate + ")" : predicate;
}

//! The version rows in the view of the chain, of main up to the schema version of the fork, whatever begin they carry
static string VersionRowsInLineage(const DuckLakeBranchChain &chain, const string &prefix) {
	auto in_lineage = ChainConjunct(chain, prefix, "begin_snapshot");
	auto fork = chain.SegmentCap(0);
	if (!fork.IsValid()) {
		return in_lineage;
	}
	auto column_prefix = prefix.empty() ? string() : prefix + ".";
	auto schema_version = column_prefix + "schema_version";
	return StringUtil::Format("%s AND (%sbranch_id <> 0 OR %s <= COALESCE((SELECT schema_version FROM "
	                          "{METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = 0 AND snapshot_id = %llu), %s))",
	                          in_lineage, column_prefix, schema_version, fork.GetIndex(), schema_version);
}

//! The rows of the prefix in the view of the chain, at or before the read snapshot when one is given
static string ChainView(const DuckLakeBranchChain &chain, const string &prefix, const string &snapshot_column,
                        const string &read_snapshot, const string &branch_column = "branch_id") {
	auto view = ChainConjunct(chain, prefix, snapshot_column, branch_column);
	if (!read_snapshot.empty()) {
		view +=
		    StringUtil::Format(" AND %s%s <= %s", prefix.empty() ? "" : prefix + ".", snapshot_column, read_snapshot);
	}
	return view;
}

//! The chain predicate over the begin snapshots of the rows of the alias, preceded by AND, empty before 2.0
static string BirthChainFilter(bool row_visibility, const DuckLakeBranchChain &chain, const string &alias) {
	return row_visibility ? " AND " + ChainConjunct(chain, alias, "begin_snapshot") : string();
}

//! The companion of a kind under the given table name
static string RowVisibilityTableStatement(const DuckLakeMetadataManager::RowVisibilityKind &kind, const string &table) {
	// (row_branch_id, row_snapshot) name the version row by its birth, branch_id the branch whose lineage ends it
	string key_definitions;
	for (auto &key : kind.key_columns) {
		key_definitions += key + " " + DuckLakeMetadataManager::RowKeyType(key) + ", ";
	}
	auto keys = StringUtil::Join(kind.key_columns, ", ");
	if (kind.key_leads) {
		return StringUtil::Format("CREATE TABLE {METADATA_CATALOG}.%s(%srow_branch_id BIGINT, row_snapshot BIGINT, "
		                          "branch_id BIGINT, end_snapshot BIGINT, PRIMARY KEY(%s, row_branch_id, row_snapshot, "
		                          "branch_id));",
		                          table, key_definitions, keys);
	}
	return StringUtil::Format("CREATE TABLE {METADATA_CATALOG}.%s(branch_id BIGINT, %srow_branch_id BIGINT, "
	                          "row_snapshot BIGINT, end_snapshot BIGINT, PRIMARY KEY(branch_id, %s, row_branch_id, "
	                          "row_snapshot));",
	                          table, key_definitions, keys);
}

string DuckLakeMetadataManager::GetRowVisibilityTableStatement(const RowVisibilityKind &kind) {
	return RowVisibilityTableStatement(kind, RowVisibilityTableName(kind.kind));
}

string DuckLakeMetadataManager::GetInlinedVisibilityTableStatement(const string &table) {
	return RowVisibilityTableStatement(InlinedCompanionKind(), table);
}

string DuckLakeMetadataManager::RowVisibility(const string &alias, const RowVisibilityKind &kind,
                                              const string &read_snapshot) {
	return RowVisibility(DuckLakeBranchChain::Main(), alias, kind, read_snapshot);
}

string DuckLakeMetadataManager::RowVisibility(const DuckLakeBranchChain &chain, const string &alias,
                                              const RowVisibilityKind &kind, const string &read_snapshot) {
	// the row is born in the view of the chain at or before the read and no end of the view closes it
	// an empty read snapshot reads the latest state
	return StringUtil::Format("%s AND NOT EXISTS (SELECT 1 FROM "
	                          "{METADATA_CATALOG}.ducklake_%s_visibility vis WHERE %s AND vis.row_branch_id = "
	                          "%s.%s AND vis.row_snapshot = %s.%s AND %s)",
	                          ChainView(chain, alias, kind.begin_column, read_snapshot, kind.branch_column), kind.kind,
	                          KeyMatches(kind, "vis", alias), alias, kind.branch_column, alias, kind.begin_column,
	                          ChainView(chain, "vis", "end_snapshot", read_snapshot));
}

//! The key columns as the row alias reads them, the literals of the constant keys
static string KeyValues(const DuckLakeMetadataManager::RowVisibilityKind &kind, const string &row_alias) {
	vector<string> keys;
	for (idx_t i = 0; i < kind.key_columns.size(); i++) {
		keys.push_back(KeyValue(kind, i, row_alias));
	}
	return StringUtil::Join(keys, ", ");
}

string DuckLakeMetadataManager::EndRows(const DuckLakeBranchChain &chain, const RowVisibilityKind &kind,
                                        const string &filter) {
	// a row born at the commit snapshot is not ended, the callers write it after the ends or leave it out
	return StringUtil::Format(R"(INSERT INTO {METADATA_CATALOG}.ducklake_%s_visibility
    (branch_id, %s, row_branch_id, row_snapshot, end_snapshot)
SELECT {BRANCH_ID}, %s, t.%s, t.%s, {SNAPSHOT_ID}
FROM {METADATA_CATALOG}.%s t
WHERE %s AND %s;
)",
	                          kind.kind, StringUtil::Join(kind.key_columns, ", "), KeyValues(kind, "t"),
	                          kind.branch_column, kind.begin_column, RowTableName(kind), filter,
	                          RowVisibility(chain, "t", kind, "{SNAPSHOT_ID}"));
}

string DuckLakeMetadataManager::EndRows(const DuckLakeBranchChain &chain, const string &kind_name,
                                        const string &filter) {
	return EndRows(chain, RowKind(kind_name), filter);
}

string DuckLakeMetadataManager::DataFileTableColumns(bool with_ranges, bool with_row_group_count) {
	return string("data_file_id BIGINT PRIMARY KEY, table_id BIGINT, ") +
	       (with_ranges ? "begin_snapshot BIGINT, end_snapshot BIGINT, " : "") +
	       "file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT, "
	       "file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, "
	       "encryption_key VARCHAR, mapping_id BIGINT, partial_max BIGINT" +
	       (with_row_group_count ? ", row_group_count BIGINT" : "");
}

string DuckLakeMetadataManager::DeleteFileTableColumns(bool with_ranges, bool with_row_group_count) {
	return string("delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, ") +
	       (with_ranges ? "begin_snapshot BIGINT, end_snapshot BIGINT, " : "") +
	       "data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT, "
	       "file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT" +
	       (with_row_group_count ? ", row_group_count BIGINT" : "");
}

string DuckLakeMetadataManager::GetDataFileTableStatement() {
	auto &catalog = transaction.GetCatalog();
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_data_file(" +
	       DataFileTableColumns(!catalog.SupportsFileVisibilityEvents(), catalog.SupportsV1_1Metadata()) + ");";
}

string DuckLakeMetadataManager::GetDeleteFileTableStatement() {
	auto &catalog = transaction.GetCatalog();
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_delete_file(" +
	       DeleteFileTableColumns(!catalog.SupportsFileVisibilityEvents(), catalog.SupportsV1_1Metadata()) + ");";
}

//! The exactness of the bounds, which the stats tables hold from 1.1 on
static string ExactnessColumns(const DuckLakeCatalog &catalog) {
	return catalog.SupportsV1_1Metadata() ? ", min_is_exact BOOLEAN, max_is_exact BOOLEAN" : "";
}

string DuckLakeMetadataManager::GetFileColumnStatsTableStatement() {
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_file_column_stats(data_file_id BIGINT, table_id "
	       "BIGINT, column_id BIGINT, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, "
	       "min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR" +
	       ExactnessColumns(transaction.GetCatalog()) + ");";
}

string DuckLakeMetadataManager::GetTableColumnStatsTableStatement() {
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_table_column_stats(table_id BIGINT, column_id BIGINT, "
	       "contains_null BOOLEAN, contains_nan BOOLEAN, min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR" +
	       ExactnessColumns(transaction.GetCatalog()) + ");";
}

static string FileVisibilityTableStatement(const string &visibility_table, const string &file_id_column,
                                           bool if_not_exists) {
	return StringUtil::Format("CREATE TABLE %s{METADATA_CATALOG}.%s(branch_id BIGINT, table_id BIGINT, %s BIGINT, "
	                          "snapshot_id BIGINT, is_delete BOOLEAN, PRIMARY KEY(branch_id, %s, is_delete));",
	                          if_not_exists ? "IF NOT EXISTS " : "", visibility_table, file_id_column, file_id_column);
}

string DuckLakeMetadataManager::GetFileVisibilityTableStatement(bool if_not_exists) {
	return FileVisibilityTableStatement("ducklake_file_visibility", "data_file_id", if_not_exists);
}

string DuckLakeMetadataManager::GetDeleteFileVisibilityTableStatement(bool if_not_exists) {
	return FileVisibilityTableStatement("ducklake_delete_file_visibility", "delete_file_id", if_not_exists);
}

//! The conjunct that keeps the files of a list of ids or of a subquery that selects them, empty without one
static string FileIdFilter(const string &file_id_column, const string &file_ids) {
	return file_ids.empty() ? string() : StringUtil::Format(" AND %s IN (%s)", file_id_column, file_ids);
}

static string FileSourceOverEvents(const string &prefix, const string &file_table, const string &visibility_table,
                                   const string &file_id_column, optional_idx table_id,
                                   const string &file_ids = string()) {
	// the aggregate gives the planners one row per file to join
	string table_filter;
	if (table_id.IsValid()) {
		table_filter = StringUtil::Format(" AND table_id = %d", table_id.GetIndex());
	}
	table_filter += FileIdFilter(file_id_column, file_ids);
	return StringUtil::Format("(SELECT f.*, v.begin_snapshot, v.end_snapshot FROM %s.%s f JOIN "
	                          "(SELECT %s, MIN(CASE WHEN is_delete THEN NULL ELSE snapshot_id END) AS begin_snapshot, "
	                          "MAX(CASE WHEN is_delete THEN snapshot_id ELSE NULL END) AS end_snapshot "
	                          "FROM %s.%s WHERE branch_id = 0%s GROUP BY %s) v ON v.%s = f.%s)",
	                          prefix, file_table, file_id_column, prefix, visibility_table, table_filter,
	                          file_id_column, file_id_column, file_id_column);
}

string DuckLakeMetadataManager::DataFileSource(bool file_events, const string &prefix, optional_idx table_id,
                                               const string &file_ids) {
	if (!file_events) {
		auto data_files = prefix + ".ducklake_data_file";
		return file_ids.empty()
		           ? data_files
		           : StringUtil::Format("(SELECT * FROM %s WHERE data_file_id IN (%s))", data_files, file_ids);
	}
	return FileSourceOverEvents(prefix, "ducklake_data_file", "ducklake_file_visibility", "data_file_id", table_id,
	                            file_ids);
}

string DuckLakeMetadataManager::DeleteFileSource(bool file_events, const string &prefix, optional_idx table_id) {
	if (!file_events) {
		return prefix + ".ducklake_delete_file";
	}
	return FileSourceOverEvents(prefix, "ducklake_delete_file", "ducklake_delete_file_visibility", "delete_file_id",
	                            table_id);
}

string DuckLakeMetadataManager::VisibilityEventRanges(const string &visibility_table, const string &file_id_column,
                                                      const DuckLakeBranchChain &chain, const string &prefix,
                                                      const string &file_ids) {
	// the earliest add is when the file became visible to the lineage, the earliest delete ends it
	return StringUtil::Format(
	    "SELECT v.table_id, v.%s, MIN(CASE WHEN v.is_delete = FALSE THEN v.snapshot_id END) AS begin_snapshot, "
	    "MIN(CASE WHEN v.is_delete = TRUE THEN v.snapshot_id END) AS end_snapshot, "
	    "MIN(CASE WHEN v.is_delete = FALSE THEN %s END) AS begin_segment "
	    "FROM %s.%s v WHERE (%s)%s GROUP BY v.table_id, v.%s "
	    "HAVING MIN(CASE WHEN v.is_delete = FALSE THEN v.snapshot_id END) IS NOT NULL",
	    file_id_column, chain.SegmentPosition("v"), prefix, visibility_table, chain.Predicate("v"),
	    FileIdFilter("v." + file_id_column, file_ids), file_id_column);
}

//! A file table joined with the per file ranges of its visibility events
static string FileSourceOverRanges(const string &prefix, const string &file_table, const string &file_id_column,
                                   const string &ranges, optional_idx table_id) {
	string outer_filter = table_id.IsValid() ? StringUtil::Format(" WHERE f.table_id = %d", table_id.GetIndex()) : "";
	return StringUtil::Format("(SELECT f.*, v.begin_snapshot, v.end_snapshot, v.begin_segment FROM %s.%s f JOIN (%s) v "
	                          "ON v.%s = f.%s AND v.table_id = f.table_id%s)",
	                          prefix, file_table, ranges, file_id_column, file_id_column, outer_filter);
}

string DuckLakeMetadataManager::DataFileSource(bool file_events, const DuckLakeBranchChain &chain, const string &prefix,
                                               optional_idx table_id, const string &file_ids) {
	if (!file_events || !chain.OnBranch()) {
		return DataFileSource(file_events, prefix, table_id, file_ids);
	}
	return FileSourceOverRanges(
	    prefix, "ducklake_data_file", "data_file_id",
	    VisibilityEventRanges("ducklake_file_visibility", "data_file_id", chain, prefix, file_ids), table_id);
}

string DuckLakeMetadataManager::DeleteFileSource(bool file_events, const DuckLakeBranchChain &chain,
                                                 const string &prefix, optional_idx table_id) {
	if (!file_events || !chain.OnBranch()) {
		return DeleteFileSource(file_events, prefix, table_id);
	}
	return FileSourceOverRanges(
	    prefix, "ducklake_delete_file", "delete_file_id",
	    VisibilityEventRanges("ducklake_delete_file_visibility", "delete_file_id", chain, prefix), table_id);
}

string DuckLakeMetadataManager::ChosenDeleteFiles(const DuckLakeBranchChain &chain, const string &source,
                                                  const string &filter, bool per_begin_snapshot) {
	D_ASSERT(chain.OnBranch());
	// the file of the segment nearest the leaf is cumulative for the reader, the later begin and id break ties
	string partition = "del_src.data_file_id";
	string order = "del_src.begin_segment DESC, del_src.begin_snapshot DESC, del_src.delete_file_id DESC";
	if (per_begin_snapshot) {
		partition += ", del_src.begin_snapshot";
		order = "del_src.begin_segment DESC, del_src.delete_file_id DESC";
	}
	return StringUtil::Format(R"(SELECT *
    FROM (
        SELECT del_src.*, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s) AS delete_file_rank
        FROM %s del_src
        WHERE %s
    ) ranked
    WHERE delete_file_rank = 1)",
	                          partition, order, source, filter);
}

bool DuckLakeMetadataManager::WritesFileVisibilityEvents() const {
	return transaction.GetCatalog().SupportsFileVisibilityEvents();
}

string DuckLakeMetadataManager::DataFiles() const {
	return DataFileSource(WritesFileVisibilityEvents(), transaction.GetCatalog().AttachedChain(), "{METADATA_CATALOG}");
}

string DuckLakeMetadataManager::DataFiles(TableIndex table_id) const {
	return DataFiles(table_id, transaction.GetCatalog().AttachedChain());
}

string DuckLakeMetadataManager::DataFiles(TableIndex table_id, const DuckLakeBranchChain &chain) const {
	return DataFileSource(WritesFileVisibilityEvents(), chain, "{METADATA_CATALOG}", table_id.index);
}

string DuckLakeMetadataManager::DeleteFiles() const {
	return DeleteFileSource(WritesFileVisibilityEvents(), transaction.GetCatalog().AttachedChain(),
	                        "{METADATA_CATALOG}");
}

string DuckLakeMetadataManager::DeleteFiles(TableIndex table_id) const {
	return DeleteFiles(table_id, transaction.GetCatalog().AttachedChain());
}

string DuckLakeMetadataManager::DeleteFiles(TableIndex table_id, const DuckLakeBranchChain &chain) const {
	return DeleteFileSource(WritesFileVisibilityEvents(), chain, "{METADATA_CATALOG}", table_id.index);
}

const DuckLakeBranchChain &DuckLakeMetadataManager::ReadChain(optional_ptr<const DuckLakeBranchChain> chain) const {
	return chain ? *chain : transaction.GetCatalog().AttachedChain();
}

//! The add event of a file on the branch of the commit as a VALUES tuple
static string AddEventTuple(idx_t branch_id, idx_t table_id, idx_t file_id, const string &snapshot) {
	return StringUtil::Format("(%d, %d, %d, %s, FALSE)", branch_id, table_id, file_id, snapshot);
}

string DuckLakeMetadataManager::FileEndEvents(const DuckLakeBranchChain &chain, const string &visibility_table,
                                              const string &file_id_column, const string &filter_column,
                                              const string &id_list, const string &snapshot) {
	// a file that has a delete event keeps it, the view of a branch can hold two add events of one file
	return StringUtil::Format(R"(INSERT INTO {METADATA_CATALOG}.%s
SELECT %s{BRANCH_ID}, v.table_id, v.%s, %s, TRUE
FROM {METADATA_CATALOG}.%s v
WHERE %s AND v.is_delete = FALSE AND v.%s IN (%s) AND NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s d
    WHERE %s AND d.is_delete = TRUE AND d.%s = v.%s);
)",
	                          visibility_table, chain.OnBranch() ? "DISTINCT " : "", file_id_column, snapshot,
	                          visibility_table, ChainConjunct(chain, "v", "snapshot_id"), filter_column, id_list,
	                          visibility_table, ChainConjunct(chain, "d", "snapshot_id"), file_id_column,
	                          file_id_column);
}

string DuckLakeMetadataManager::GetCreateTableStatements() {
	vector<string> statements;
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_metadata(key VARCHAR NOT NULL, value VARCHAR NOT "
	                     "NULL, scope VARCHAR, scope_id BIGINT);");
	statements.push_back(GetSnapshotTableStatement());
	statements.push_back(GetSnapshotChangesTableStatement());
	statements.push_back(GetSchemaTableStatement());
	statements.push_back(GetTableTableStatement());
	statements.push_back(GetViewTableStatement());
	statements.push_back(GetTagTableStatement());
	statements.push_back(GetColumnTagTableStatement());
	statements.push_back(GetDataFileTableStatement());
	statements.push_back(GetFileColumnStatsTableStatement());
	statements.push_back(
	    "CREATE TABLE {METADATA_CATALOG}.ducklake_file_variant_stats(data_file_id BIGINT, table_id BIGINT, column_id "
	    "BIGINT, variant_path VARCHAR, shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count "
	    "BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);");
	statements.push_back(GetDeleteFileTableStatement());
	statements.push_back(GetColumnTableStatement());
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_table_stats(table_id BIGINT, record_count BIGINT, "
	                     "next_row_id BIGINT, file_size_bytes BIGINT);");
	statements.push_back(GetTableColumnStatsTableStatement());
	statements.push_back(GetPartitionInfoTableStatement());
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_partition_column(partition_id BIGINT, table_id "
	                     "BIGINT, partition_key_index BIGINT, column_id BIGINT, transform VARCHAR);");
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_file_partition_value(data_file_id BIGINT, table_id "
	                     "BIGINT, partition_key_index BIGINT, partition_value VARCHAR);");
	statements.push_back(GetFilesScheduledForDeletionTableStatement());
	statements.push_back(GetInlinedDataTablesTableStatement());
	statements.push_back(GetColumnMappingTableStatement());
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_name_mapping(mapping_id BIGINT, column_id BIGINT, "
	                     "source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT, is_partition BOOLEAN);");
	statements.push_back(GetSchemaVersionsTableStatement());
	statements.push_back(GetMacroTableStatement());
	statements.push_back("CREATE TABLE {METADATA_CATALOG}.ducklake_macro_impl(macro_id BIGINT, impl_id BIGINT, dialect "
	                     "VARCHAR, sql VARCHAR, type VARCHAR);");
	statements.push_back(
	    "CREATE TABLE {METADATA_CATALOG}.ducklake_macro_parameters(macro_id BIGINT, impl_id BIGINT,column_id BIGINT, "
	    "parameter_name VARCHAR, parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR);");
	statements.push_back(GetSortInfoTableStatement());
	statements.push_back(
	    "CREATE TABLE {METADATA_CATALOG}.ducklake_sort_expression(sort_id BIGINT, table_id BIGINT, sort_key_index "
	    "BIGINT, expression VARCHAR, dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR);");
	auto &catalog = transaction.GetCatalog();
	if (catalog.SupportsV1_1Metadata()) {
		statements.push_back(GetViewColumnTagTableStatement());
	}
	if (catalog.SupportsRowVisibility()) {
		// the tables of 2.0: the snapshot tags, the branches, the id counters, the file events and the row companions
		statements.push_back(GetSnapshotTagTableStatement());
		statements.push_back(GetBranchTableStatement());
		statements.push_back(GetMainBranchRowStatement());
		statements.push_back(GetIdCounterTableStatement());
		statements.push_back(GetColumnIdCounterTableStatement());
		statements.push_back(GetFileVisibilityTableStatement());
		statements.push_back(GetDeleteFileVisibilityTableStatement());
		for (auto &kind : RowVisibilityKinds()) {
			statements.push_back(GetRowVisibilityTableStatement(kind));
		}
		statements.push_back(GetInlinedVisibilityTableStatement(RowVisibilityTableName("inlined_data")));
		statements.push_back(GetSnapshotRemapTableStatement());
	}
	return "\n" + StringUtil::Join(statements, "\n") + "\n";
}

string DuckLakeMetadataManager::GetVersionString() {
	return DuckLakeVersionToString(transaction.GetCatalog().GetDuckLakeVersion());
}

void DuckLakeMetadataManager::MigrateV01() {
	string migrate_query = R"(
ALTER TABLE {METADATA_CATALOG}.ducklake_schema ADD COLUMN path VARCHAR DEFAULT '';
ALTER TABLE {METADATA_CATALOG}.ducklake_schema ADD COLUMN path_is_relative BOOLEAN DEFAULT TRUE;
ALTER TABLE {METADATA_CATALOG}.ducklake_table ADD COLUMN path VARCHAR DEFAULT '';
ALTER TABLE {METADATA_CATALOG}.ducklake_table ADD COLUMN path_is_relative BOOLEAN DEFAULT TRUE;
ALTER TABLE {METADATA_CATALOG}.ducklake_metadata ADD COLUMN scope VARCHAR;
ALTER TABLE {METADATA_CATALOG}.ducklake_metadata ADD COLUMN scope_id BIGINT;
ALTER TABLE {METADATA_CATALOG}.ducklake_data_file ADD COLUMN mapping_id BIGINT;
CREATE TABLE {METADATA_CATALOG}.ducklake_column_mapping(mapping_id BIGINT, table_id BIGINT, type VARCHAR);
CREATE TABLE {METADATA_CATALOG}.ducklake_name_mapping(mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT, parent_column BIGINT);
UPDATE {METADATA_CATALOG}.ducklake_partition_column SET column_id = (SELECT LIST(column_id ORDER BY column_order ASC) FROM {METADATA_CATALOG}.ducklake_column WHERE table_id = ducklake_partition_column.table_id AND parent_column IS NULL AND end_snapshot IS NULL)[ducklake_partition_column.column_id + 1];
UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '0.2' WHERE key = 'version';
	)";
	auto result = Execute(migrate_query);
	result->ThrowIfError("Failed to migrate DuckLake from v0.1 to v0.2: ");
}

void DuckLakeMetadataManager::ExecuteMigration(string migrate_query, bool allow_failures, const string &from_version,
                                               const string &to_version) {
	if (allow_failures) {
		migrate_query = StringUtil::Replace(migrate_query, "{IF_NOT_EXISTS}", "IF NOT EXISTS");
		migrate_query = StringUtil::Replace(migrate_query, "{IF_EXISTS}", "IF EXISTS");
		migrate_query =
		    StringUtil::Replace(migrate_query, "{WHERE_EMPTY}",
		                        "WHERE NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_schema_versions);");
	} else {
		// All our place-holders are empty, so if any of these exist it will fail
		migrate_query = StringUtil::Replace(migrate_query, "{IF_NOT_EXISTS}", "");
		migrate_query = StringUtil::Replace(migrate_query, "{IF_EXISTS}", "");
		migrate_query = StringUtil::Replace(migrate_query, "{WHERE_EMPTY}", "");
	}
	auto result = Execute(migrate_query);
	result->ThrowIfError("Failed to migrate DuckLake from v" + from_version + " to v" + to_version + ":");
}

void DuckLakeMetadataManager::MigrateV02(bool allow_failures) {
	string migrate_query = R"(
ALTER TABLE {METADATA_CATALOG}.ducklake_name_mapping ADD COLUMN {IF_NOT_EXISTS} is_partition BOOLEAN DEFAULT false;
ALTER TABLE {METADATA_CATALOG}.ducklake_snapshot_changes ADD COLUMN {IF_NOT_EXISTS} author VARCHAR DEFAULT NULL;
ALTER TABLE {METADATA_CATALOG}.ducklake_snapshot_changes ADD COLUMN {IF_NOT_EXISTS} commit_message VARCHAR DEFAULT NULL;
ALTER TABLE {METADATA_CATALOG}.ducklake_snapshot_changes ADD COLUMN {IF_NOT_EXISTS} commit_extra_info VARCHAR DEFAULT NULL;
UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '0.3' WHERE key = 'version';
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_schema_versions(begin_snapshot BIGINT, schema_version BIGINT);
INSERT INTO {METADATA_CATALOG}.ducklake_schema_versions SELECT * FROM (SELECT MIN(snapshot_id), schema_version FROM {METADATA_CATALOG}.ducklake_snapshot GROUP BY schema_version ORDER BY schema_version ASC) t {WHERE_EMPTY};
ALTER TABLE {IF_EXISTS} {METADATA_CATALOG}.ducklake_file_column_statistics RENAME TO ducklake_file_column_stats;
ALTER TABLE {METADATA_CATALOG}.ducklake_file_column_stats ADD COLUMN {IF_NOT_EXISTS} extra_stats VARCHAR DEFAULT NULL;
ALTER TABLE {METADATA_CATALOG}.ducklake_table_column_stats ADD COLUMN {IF_NOT_EXISTS} extra_stats VARCHAR DEFAULT NULL;
	)";
	ExecuteMigration(migrate_query, allow_failures, "0.2", "0.3");
}

void DuckLakeMetadataManager::MigrateV03(bool allow_failures) {
	string migrate_query = R"(
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_macro(schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT);
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_macro_impl(macro_id BIGINT, impl_id BIGINT, dialect VARCHAR, sql VARCHAR, type VARCHAR);
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_macro_parameters(macro_id BIGINT, impl_id BIGINT,column_id BIGINT, parameter_name VARCHAR, parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR);
ALTER TABLE {METADATA_CATALOG}.ducklake_column ADD COLUMN {IF_NOT_EXISTS} default_value_type VARCHAR DEFAULT 'literal';
UPDATE {METADATA_CATALOG}.ducklake_column SET default_value_type = 'literal' WHERE default_value_type IS NULL;
ALTER TABLE {METADATA_CATALOG}.ducklake_column ADD COLUMN {IF_NOT_EXISTS} default_value_dialect VARCHAR DEFAULT NULL;
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_sort_info(sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT);
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_sort_expression(sort_id BIGINT, table_id BIGINT, sort_key_index BIGINT, expression VARCHAR, dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR);
CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_file_variant_stats(data_file_id BIGINT, table_id BIGINT, column_id BIGINT, variant_path VARCHAR, shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR);
ALTER TABLE {METADATA_CATALOG}.ducklake_schema_versions ADD COLUMN {IF_NOT_EXISTS} table_id BIGINT;
ALTER TABLE {METADATA_CATALOG}.ducklake_data_file ADD COLUMN {IF_NOT_EXISTS} partial_max BIGINT;
ALTER TABLE {METADATA_CATALOG}.ducklake_delete_file ADD COLUMN {IF_NOT_EXISTS} partial_max BIGINT;
CREATE TEMP TABLE {IF_NOT_EXISTS} __ducklake_partial_max_migration AS
SELECT data_file_id, TRY_CAST(regexp_extract(partial_file_info, 'partial_max:(\d+)', 1) AS BIGINT) AS partial_max
FROM {METADATA_CATALOG}.ducklake_data_file
WHERE partial_file_info IS NOT NULL AND partial_file_info LIKE '%partial_max:%';
ALTER TABLE {METADATA_CATALOG}.ducklake_data_file DROP COLUMN {IF_EXISTS} partial_file_info;
UPDATE {METADATA_CATALOG}.ducklake_data_file AS df
SET partial_max = m.partial_max
FROM __ducklake_partial_max_migration m
WHERE df.data_file_id = m.data_file_id;
DROP TABLE IF EXISTS __ducklake_partial_max_migration;
UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '0.4' WHERE key = 'version';
	)";
	ExecuteMigration(migrate_query, allow_failures, "0.3", "0.4");

	auto migrate_schema_versions = Execute(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_schema_versions (table_id, begin_snapshot, schema_version)
SELECT t.table_id, sv.begin_snapshot, sv.schema_version
FROM {METADATA_CATALOG}.ducklake_schema_versions sv
JOIN {METADATA_CATALOG}.ducklake_table t
  ON sv.begin_snapshot BETWEEN t.begin_snapshot
                           AND COALESCE(t.end_snapshot, sv.begin_snapshot)
WHERE sv.table_id IS NULL;
)");
	if (!allow_failures) {
		migrate_schema_versions->ThrowIfError("Failed to migrate schema_versions to per-table tracking: ");
	}
	auto delete_global_entries = Execute(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_schema_versions WHERE table_id IS NULL;
)");
	if (!allow_failures) {
		delete_global_entries->ThrowIfError("Failed to clean up global schema_versions entries: ");
	}
	MigrateInlinedDataTypes();
}

void DuckLakeMetadataManager::MigrateV04() {
	auto result = Execute(R"(
UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '1.0' WHERE key = 'version';
	)");
	result->ThrowIfError("Failed to migrate DuckLake from v0.4 to v1.0: ");
}

struct DuckLakeAddedColumn {
	const char *table;
	const char *column;
	const char *type;
};

static constexpr const DuckLakeAddedColumn V1_1_ADDED_COLUMNS[] = {
    {"ducklake_data_file", "row_group_count", "BIGINT"},
    {"ducklake_delete_file", "row_group_count", "BIGINT"},
    {"ducklake_file_column_stats", "min_is_exact", "BOOLEAN DEFAULT NULL"},
    {"ducklake_file_column_stats", "max_is_exact", "BOOLEAN DEFAULT NULL"},
    {"ducklake_table_column_stats", "min_is_exact", "BOOLEAN DEFAULT NULL"},
    {"ducklake_table_column_stats", "max_is_exact", "BOOLEAN DEFAULT NULL"},
    {"ducklake_schema", "parent_schema_id", "BIGINT"}};

static string V1_1MigrationQuery(bool has_additions) {
	string query;
	if (!has_additions) {
		for (auto &added : V1_1_ADDED_COLUMNS) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s ADD COLUMN {IF_NOT_EXISTS} %s %s;\n",
			                            added.table, added.column, added.type);
		}
		query += R"(CREATE TABLE {IF_NOT_EXISTS} {METADATA_CATALOG}.ducklake_view_column_tag(
	view_id BIGINT, column_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT, key VARCHAR, value VARCHAR
);
)";
	}
	query += "UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '1.1' WHERE key = 'version';\n";
	return query;
}

//! One statement that binds a column of every listed table, so one round trip tells whether the catalog has them all
static string ColumnProbeSql(const vector<std::pair<string, string>> &columns) {
	vector<string> sources;
	for (idx_t i = 0; i < columns.size(); i++) {
		// a qualified column cannot resolve to the same column of an earlier subquery
		auto alias = "probed_" + to_string(i);
		sources.push_back(StringUtil::Format("(SELECT %s.%s FROM {METADATA_CATALOG}.%s %s LIMIT 0)", alias,
		                                     columns[i].second, columns[i].first, alias));
	}
	return "SELECT 1 FROM " + StringUtil::Join(sources, ", ");
}

bool DuckLakeMetadataManager::HasV1_1Layout() {
	// the first batch takes the tables away by name, the next rebuilds the snapshot table with its branch key
	vector<std::pair<string, string>> tables {{"ducklake_snapshot", "snapshot_id"},
	                                          {"ducklake_snapshot_changes", "snapshot_id"},
	                                          {"ducklake_data_file", "data_file_id"},
	                                          {"ducklake_delete_file", "delete_file_id"}};
	if (Query(ColumnProbeSql(tables))->HasError()) {
		return false;
	}
	vector<std::pair<string, string>> rebuilt {{"ducklake_snapshot", "branch_id"}};
	return Query(ColumnProbeSql(rebuilt))->HasError();
}

bool DuckLakeMetadataManager::HasV1_1Additions() {
	vector<std::pair<string, string>> columns {{"ducklake_view_column_tag", "*"}};
	for (auto &added : V1_1_ADDED_COLUMNS) {
		columns.emplace_back(added.table, added.column);
	}
	return !Query(ColumnProbeSql(columns))->HasError();
}

void DuckLakeMetadataManager::MigrateInlinedSchemaVersions() {
	// the commit of an inlined table is only known while the snapshot before that commit exists
	auto result = Execute(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_schema_versions (begin_snapshot, schema_version, table_id)
SELECT DISTINCT commits.snapshot_id, idt.schema_version, idt.table_id
FROM (
	SELECT snapshot_id, schema_version, LAG(snapshot_id) OVER (ORDER BY snapshot_id ASC) AS previous_snapshot_id,
		LAG(schema_version) OVER (ORDER BY snapshot_id ASC) AS previous_schema_version
	FROM {METADATA_CATALOG}.ducklake_snapshot
) commits
JOIN {METADATA_CATALOG}.ducklake_inlined_data_tables idt
	ON idt.schema_version > commits.previous_schema_version AND idt.schema_version <= commits.schema_version
WHERE commits.previous_snapshot_id = commits.snapshot_id - 1
AND commits.previous_schema_version < commits.schema_version
AND NOT EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_schema_versions sv
	WHERE sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version
) AND (
	SELECT COUNT(*) FROM {METADATA_CATALOG}.ducklake_schema_versions sv
	WHERE sv.table_id = idt.table_id AND sv.begin_snapshot <= commits.snapshot_id
) > 1;
)");
	result->ThrowIfError("Failed to add the schema versions of inlined-data tables while migrating to v1.1: ");
}

void DuckLakeMetadataManager::MigrateRenamedFieldDefaults() {
	// the defaults of a struct field cannot change, so a later row of the field without them lost them in a rename
	auto result = Execute(R"(
UPDATE {METADATA_CATALOG}.ducklake_column AS renamed
SET initial_default = original.initial_default, default_value = original.default_value,
	default_value_type = original.default_value_type, default_value_dialect = original.default_value_dialect
FROM {METADATA_CATALOG}.ducklake_column AS original
WHERE renamed.parent_column IS NOT NULL AND renamed.initial_default IS NULL
AND original.table_id = renamed.table_id AND original.column_id = renamed.column_id
AND original.initial_default IS NOT NULL AND original.begin_snapshot < renamed.begin_snapshot
AND NOT EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_column later
	WHERE later.table_id = original.table_id AND later.column_id = original.column_id
	AND later.initial_default IS NOT NULL AND later.begin_snapshot > original.begin_snapshot
	AND later.begin_snapshot < renamed.begin_snapshot
);
)");
	result->ThrowIfError("Failed to restore the defaults of renamed struct fields while migrating to v1.1: ");
}

//! A bound that a FLOAT file writes, but that reads differently as DOUBLE
static string FloatBoundSql(const string &bound) {
	return StringUtil::Format("(TRY_CAST(TRY_CAST(%s AS REAL) AS VARCHAR) = %s AND TRY_CAST(TRY_CAST(%s AS REAL) AS "
	                          "DOUBLE PRECISION) <> TRY_CAST(%s AS DOUBLE PRECISION))",
	                          bound, bound, bound, bound);
}

//! A timestamp bound with more fractional digits than the column type keeps
static string FinerTimestampBoundSql(const string &bound) {
	return StringUtil::Format("length(regexp_extract(%s, '\\.([0-9]+)', 1)) > (SELECT min(CASE column_type WHEN "
	                          "'timestamp_s' THEN 0 WHEN 'timestamp_ms' THEN 3 ELSE 6 END) FROM "
	                          "{METADATA_CATALOG}.ducklake_column AS col WHERE col.table_id = stats.table_id AND "
	                          "col.column_id = stats.column_id AND col.column_type IN ('timestamp', 'timestamp_ms', "
	                          "'timestamp_s'))",
	                          bound);
}

void DuckLakeMetadataManager::MigrateRetypedBounds() {
	// older versions stored the bounds of added files in the type of the file and kept the bounds of a file across a
	// type change, while the column history does not show the type of every file, so those bounds become unknown
	auto column_has_type = [](const string &types) {
		return StringUtil::Format(R"(EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_column AS col
	WHERE col.table_id = stats.table_id AND col.column_id = stats.column_id AND col.column_type IN (%s)
))",
		                          types);
	};
	auto retyped = string(R"(EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_column AS col
	WHERE col.table_id = stats.table_id AND col.column_id = stats.column_id AND col.column_type <> 'float64'
))");
	auto added_file = string(R"(EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_data_file AS added
	WHERE added.data_file_id = stats.data_file_id AND added.mapping_id IS NOT NULL
))");
	auto table_has_added_file = string(R"(EXISTS (
	SELECT 1 FROM {METADATA_CATALOG}.ducklake_data_file AS added
	WHERE added.table_id = stats.table_id AND added.mapping_id IS NOT NULL
))");
	auto float_column = column_has_type("'float64'");
	auto timestamp_column = column_has_type("'timestamp', 'timestamp_ms', 'timestamp_s'");
	auto timestamptz_column = column_has_type("'timestamptz'");
	string query;
	query +=
	    StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_file_column_stats AS stats
SET min_value = CASE WHEN %s THEN NULL ELSE stats.min_value END,
	max_value = CASE WHEN %s THEN NULL ELSE stats.max_value END
WHERE %s AND (%s OR %s) AND (%s OR %s);)",
	                       FloatBoundSql("stats.min_value"), FloatBoundSql("stats.max_value"), float_column, retyped,
	                       added_file, FloatBoundSql("stats.min_value"), FloatBoundSql("stats.max_value"));
	query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_file_column_stats AS stats
SET min_value = CASE WHEN %s THEN NULL ELSE stats.min_value END,
	max_value = CASE WHEN %s THEN NULL ELSE stats.max_value END
WHERE %s AND %s AND (%s OR %s);)",
	                            FinerTimestampBoundSql("stats.min_value"), FinerTimestampBoundSql("stats.max_value"),
	                            timestamp_column, added_file, FinerTimestampBoundSql("stats.min_value"),
	                            FinerTimestampBoundSql("stats.max_value"));
	// the release dropped the nanoseconds of these bounds
	query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_file_column_stats AS stats SET min_value = NULL, max_value = NULL
WHERE %s AND %s AND (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL);)",
	                            timestamptz_column, added_file);
	// table bounds merged from those files can hide a larger value
	query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_table_column_stats AS stats SET min_value = NULL, max_value = NULL
WHERE (stats.min_value IS NOT NULL OR stats.max_value IS NOT NULL)
AND ((%s AND (%s OR %s)) OR ((%s OR %s) AND %s));)",
	                            float_column, retyped, table_has_added_file, timestamp_column, timestamptz_column,
	                            table_has_added_file);
	auto result = Execute(query);
	result->ThrowIfError("Failed to clear the bounds of retyped columns while migrating to v1.1: ");
}

void DuckLakeMetadataManager::MigrateV10(bool from_dev1) {
	// rename first so a conflict aborts before the version is updated, dev catalogs may already be renamed
	MigrateInlinedColumnNames(from_dev1);
	MigrateInlinedSchemaVersions();
	MigrateRenamedFieldDefaults();
	MigrateRetypedBounds();
	MigrateInlinedDataTypes();
	// DDL locks the metadata tables exclusively on Postgres, skip it when a dev catalog has every addition
	auto has_additions = from_dev1 && HasV1_1Additions();
	ExecuteMigration(V1_1MigrationQuery(has_additions), from_dev1, from_dev1 ? "1.1-dev1" : "1.0", "1.1");
}

string DuckLakeMetadataManager::GetSnapshotTagTableStatement() {
	// snapshot_branch_id is the branch of the tagged snapshot, last like the column a migrated catalog adds
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_snapshot_tag(tag_name VARCHAR, snapshot_id BIGINT, "
	       "begin_snapshot BIGINT, expires_at TIMESTAMPTZ, branch_id BIGINT DEFAULT 0, snapshot_branch_id BIGINT "
	       "DEFAULT 0);";
}

string DuckLakeMetadataManager::GetBranchTableStatement() {
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_branch(branch_id BIGINT PRIMARY KEY, branch_name VARCHAR, "
	       "parent_id BIGINT, parent_branch_snapshot BIGINT);";
}

string DuckLakeMetadataManager::GetMainBranchRowStatement() {
	return "INSERT INTO {METADATA_CATALOG}.ducklake_branch SELECT 0, 'main', NULL, NULL "
	       "WHERE NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_branch WHERE branch_id = 0);";
}

string DuckLakeMetadataManager::GetIdCounterTableStatement() {
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_id_counter(next_catalog_id BIGINT, next_file_id BIGINT);";
}

string DuckLakeMetadataManager::ReadIdCounterSql() {
	return "SELECT next_catalog_id, next_file_id FROM {METADATA_CATALOG}.ducklake_id_counter;";
}

DuckLakeIdCounter DuckLakeMetadataManager::ParseIdCounter(QueryResult &result) {
	result.ThrowIfError("Failed to read the id counter from DuckLake: ");
	DuckLakeIdCounter id_counter;
	idx_t row_count = 0;
	bool has_counters = true;
	for (auto &row : result) {
		row_count++;
		if (row.IsNull(0) || row.IsNull(1)) {
			has_counters = false;
			continue;
		}
		id_counter.next_catalog_id = row.GetValue<idx_t>(0);
		id_counter.next_file_id = row.GetValue<idx_t>(1);
	}
	if (row_count != 1 || !has_counters) {
		ThrowCorruptIdCounter();
	}
	return id_counter;
}

void DuckLakeMetadataManager::ThrowCorruptIdCounter() {
	throw InvalidInputException("Corrupt DuckLake - the id counter does not hold one row");
}

const char *DuckLakeMetadataManager::TransactionConflictPrefix() {
	return "Transaction conflict";
}

//! The guarded counters as their conflict texts name them
static constexpr const char *ID_COUNTER_NAME = "the id counter";
static constexpr const char *ROW_ID_COUNTER_NAME = "the row id counter of table ";
static constexpr const char *COLUMN_ID_COUNTER_NAME = "the column id counter of table ";

//! The text the cast of a guarded counter fails with, the retry of a commit takes it for a conflict
static string CounterConflictText(const string &counter) {
	return StringUtil::Format("'%s - another commit moved %s'", DuckLakeMetadataManager::TransactionConflictPrefix(),
	                          counter);
}

//! Whether the text names a guarded counter as its conflict text does
static bool NamesGuardedCounter(const string &counter) {
	if (counter == ID_COUNTER_NAME) {
		return true;
	}
	for (auto &name : {string(ROW_ID_COUNTER_NAME), string(COLUMN_ID_COUNTER_NAME)}) {
		if (!StringUtil::StartsWith(counter, name)) {
			continue;
		}
		// the id of the table as the guards print it
		auto table_id = counter.substr(name.size());
		auto largest_id = to_string(NumericLimits<idx_t>::Maximum());
		if (table_id.empty() || table_id.size() > largest_id.size() || (table_id.size() > 1 && table_id[0] == '0')) {
			return false;
		}
		for (auto digit : table_id) {
			if (!StringUtil::CharacterIsDigit(digit)) {
				return false;
			}
		}
		return table_id.size() < largest_id.size() || table_id <= largest_id;
	}
	return false;
}

string DuckLakeMetadataManager::EmbeddedCounterConflict(const string &message) {
	auto embedded = string(TransactionConflictPrefix()) + " - another commit moved ";
	for (auto start = message.find(embedded); start != string::npos; start = message.find(embedded, start + 1)) {
		auto end = message.find_first_of("'\"\n", start);
		auto text_end = end == string::npos ? message.size() : end;
		bool ends_line = end == string::npos || message[end] == '\n';
		// the failed cast quotes the text, a commit that reported it gave it a line of its own
		bool quoted = start > 0 && !ends_line && message[start - 1] == message[end];
		bool own_line = ends_line && (start == 0 || message[start - 1] == '\n');
		auto counter_start = start + embedded.size();
		if ((quoted || own_line) && NamesGuardedCounter(message.substr(counter_start, text_end - counter_start))) {
			return message.substr(start, text_end - start);
		}
	}
	return string();
}

//! A value whose cast fails with the conflict text unless the row holds what the commit read
static string GuardedCounterSql(const string &holds_read, idx_t value, const string &conflict_text) {
	return StringUtil::Format("CAST(CASE WHEN %s THEN '%d' ELSE %s END AS BIGINT)", holds_read, value, conflict_text);
}

string DuckLakeMetadataManager::MoveIdCounterSql(const DuckLakeIdCounter &read, const DuckLakeIdCounter &ended) {
	auto holds_read =
	    StringUtil::Format("next_catalog_id = %llu AND next_file_id = %llu", read.next_catalog_id, read.next_file_id);
	auto next_catalog_id = GuardedCounterSql(holds_read, ended.next_catalog_id, CounterConflictText(ID_COUNTER_NAME));
	return StringUtil::Format(
	    "UPDATE {METADATA_CATALOG}.ducklake_id_counter SET next_catalog_id = %s, next_file_id = %llu;", next_catalog_id,
	    ended.next_file_id);
}

string DuckLakeMetadataManager::GetSnapshotRemapTableStatement(bool if_not_exists) {
	// a snapshot of branch_id was the snapshot old_snapshot_id of the branch a merge or a rebase ended
	return StringUtil::Format("CREATE TABLE %s{METADATA_CATALOG}.ducklake_snapshot_remap(branch_id BIGINT, "
	                          "merge_snapshot_id BIGINT, old_branch_id BIGINT, old_snapshot_id BIGINT, new_snapshot_id "
	                          "BIGINT, PRIMARY KEY(branch_id, new_snapshot_id));",
	                          if_not_exists ? "IF NOT EXISTS " : "");
}

string DuckLakeMetadataManager::GetColumnIdCounterTableStatement() {
	return "CREATE TABLE {METADATA_CATALOG}.ducklake_column_id_counter(table_id BIGINT, next_column_id BIGINT);";
}

string DuckLakeMetadataManager::ReadColumnCountersSql(const vector<TableIndex> &table_ids) {
	return StringUtil::Format("SELECT table_id, next_column_id FROM {METADATA_CATALOG}.ducklake_column_id_counter "
	                          "WHERE table_id IN (%s);",
	                          GenerateIDList(table_ids));
}

map<TableIndex, idx_t> DuckLakeMetadataManager::ParseColumnCounters(QueryResult &result) {
	result.ThrowIfError("Failed to read the column id counter from DuckLake: ");
	map<TableIndex, idx_t> counters;
	for (auto &row : result) {
		if (row.IsNull(0)) {
			continue;
		}
		auto table_id = TableIndex(row.GetValue<idx_t>(0));
		if (row.IsNull(1) || !counters.emplace(table_id, row.GetValue<idx_t>(1)).second) {
			throw InvalidInputException("Corrupt DuckLake - the column id counter does not hold one row for table %d",
			                            table_id.index);
		}
	}
	return counters;
}

string DuckLakeMetadataManager::MoveColumnCounterSql(TableIndex table_id, const DuckLakeColumnCounterMove &move) {
	auto conflict_text = CounterConflictText(COLUMN_ID_COUNTER_NAME + to_string(table_id.index));
	auto next_column_id =
	    GuardedCounterSql(StringUtil::Format("next_column_id = %d", move.read), move.ended, conflict_text);
	return StringUtil::Format(
	    "UPDATE {METADATA_CATALOG}.ducklake_column_id_counter SET next_column_id = %s WHERE table_id = %d;",
	    next_column_id, table_id.index);
}

string DuckLakeMetadataManager::MissingColumnCounterRowText(TableIndex table_id) {
	return StringUtil::Format("The column id counter holds no row for the table with index \"%d\" - another "
	                          "transaction has dropped the table, or a DuckLake build without the column id counter "
	                          "created it",
	                          table_id.index);
}

string DuckLakeMetadataManager::BranchesQuery() {
	return R"(
SELECT branch_id, branch_name, parent_id, parent_branch_snapshot
FROM {METADATA_CATALOG}.ducklake_branch;)";
}

vector<DuckLakeBranchInfo> DuckLakeMetadataManager::ReadBranches(QueryResult &result) {
	vector<DuckLakeBranchInfo> branches;
	for (auto &row : result) {
		DuckLakeBranchInfo branch;
		// the primary key of a SQLite catalog accepts a row without an id
		if (!TryReadValue(row, 0, branch.branch_id)) {
			throw InvalidInputException("Corrupt DuckLake - a branch has no id");
		}
		// a row without a name reads as an empty name, not as the text NULL
		TryReadValue(row, 1, branch.name);
		branch.parent_id = OptIdx(row, 2);
		branch.parent_branch_snapshot = OptIdx(row, 3);
		branches.push_back(std::move(branch));
	}
	return branches;
}

vector<DuckLakeBranchInfo> DuckLakeMetadataManager::LoadBranches() {
	auto result = Query(BranchesQuery());
	result->ThrowIfError("Failed to get branches from DuckLake: ");
	return ReadBranches(*result);
}

string DuckLakeMetadataManager::BranchStepsQuery(const DuckLakeBranchSide &side) {
	// an expiry deletes the snapshot row of a snapshot and keeps its changes row
	return StringUtil::Format(R"(
SELECT snapshot_id, snapshot_time, schema_version, changes_made, author, commit_message, commit_extra_info, branch_id,
       s.snapshot_id IS NOT NULL
FROM {METADATA_CATALOG}.ducklake_snapshot s
FULL JOIN {METADATA_CATALOG}.ducklake_snapshot_changes USING (snapshot_id, branch_id)
WHERE %s
ORDER BY snapshot_id ASC;)",
	                          side.Predicate());
}

vector<DuckLakeBranchStep> DuckLakeMetadataManager::ReadBranchSteps(QueryResult &result) {
	vector<DuckLakeBranchStep> steps;
	for (auto &row : result) {
		DuckLakeBranchStep step;
		step.snapshot_id = row.GetValue<idx_t>(0);
		step.has_snapshot = row.GetValue<bool>(8);
		TryReadValue(row, 3, step.changes_made);
		steps.push_back(step);
	}
	return steps;
}

//! Counts the ids above one snapshot up to another as expired
static void CountExpiredSteps(DuckLakeExpiredBranchSteps &expired, idx_t after_snapshot, idx_t last_snapshot) {
	if (after_snapshot >= last_snapshot) {
		return;
	}
	if (expired.count == 0) {
		expired.first_snapshot = after_snapshot + 1;
	}
	expired.count += last_snapshot - after_snapshot;
	expired.last_snapshot = last_snapshot;
}

DuckLakeExpiredBranchSteps DuckLakeMetadataManager::ExpiredBranchSteps(const DuckLakeBranchSide &side,
                                                                       const vector<DuckLakeBranchStep> &steps) {
	// the set orders the ids, a result can arrive out of order
	set<idx_t> present;
	for (auto &step : steps) {
		if (step.has_snapshot) {
			present.insert(step.snapshot_id);
		}
	}
	// the ids of a chain are contiguous, so an id of the side without a snapshot row was expired
	DuckLakeExpiredBranchSteps expired;
	idx_t below = side.after_snapshot;
	for (auto snapshot_id : present) {
		CountExpiredSteps(expired, below, snapshot_id - 1);
		below = snapshot_id;
	}
	CountExpiredSteps(expired, below, side.last_snapshot);
	return expired;
}

string DuckLakeMetadataManager::TableVersionsQuery(const DuckLakeBranchSide &side) {
	auto &kind = RowKind("table");
	auto head = to_string(side.last_snapshot);
	// the rows of the chain up to the head, a table the head no longer holds keeps its ended rows
	return StringUtil::Format(R"(
SELECT t.table_id, t.begin_snapshot, t.schema_id, t.table_name, %s, %s
FROM {METADATA_CATALOG}.ducklake_table t
WHERE %s;)",
	                          RowVisibility(side.chain, "t", kind, head),
	                          RowVisibility(side.chain, "t", kind, to_string(side.after_snapshot)),
	                          ChainView(side.chain, "t", kind.begin_column, head, kind.branch_column));
}

vector<DuckLakeTableVersion> DuckLakeMetadataManager::ReadTableVersions(QueryResult &result) {
	vector<DuckLakeTableVersion> versions;
	for (auto &row : result) {
		DuckLakeTableVersion version;
		version.table_id = TableIndex(row.GetValue<idx_t>(0));
		version.begin_snapshot = row.GetValue<idx_t>(1);
		version.schema_id = SchemaIndex(row.GetValue<idx_t>(2));
		version.table_name = row.GetValue<string>(3);
		version.at_head = row.GetValue<bool>(4);
		version.at_shared = row.GetValue<bool>(5);
		versions.push_back(std::move(version));
	}
	return versions;
}

vector<DuckLakeTableVersion> DuckLakeMetadataManager::LoadTableVersions(const DuckLakeBranchSide &side) {
	auto result = Query(TableVersionsQuery(side));
	result->ThrowIfError("Failed to get the table names of a branch from DuckLake: ");
	return ReadTableVersions(*result);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::QueryBranchSteps(const DuckLakeBranchSide &side) {
	auto result = Query(BranchStepsQuery(side));
	result->ThrowIfError("Failed to get the snapshot changes of a branch from DuckLake: ");
	return result;
}

string DuckLakeMetadataManager::NewestOwnSnapshotQuery(idx_t branch_id) {
	return StringUtil::Format(
	    "SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = %llu;", branch_id);
}

string DuckLakeMetadataManager::NewestOwnSnapshotRowQuery(idx_t branch_id) {
	// the version column of the head query is not read here, the branch follows it
	return StringUtil::Format("SELECT snapshot_id, schema_version, next_catalog_id, next_file_id, NULL, branch_id "
	                          "FROM {METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = %llu "
	                          "ORDER BY snapshot_id DESC LIMIT 1;",
	                          branch_id);
}

vector<DuckLakeMetadataManager::BranchKeyedTable> DuckLakeMetadataManager::BranchKeyedTables() {
	vector<BranchKeyedTable> tables;
	tables.push_back({"ducklake_file_visibility", {"branch_id"}, {"snapshot_id"}});
	tables.push_back({"ducklake_delete_file_visibility", {"branch_id"}, {"snapshot_id"}});
	for (auto &kind : RowVisibilityKinds()) {
		// an end names the branch that wrote it and the branch its version row was born on
		tables.push_back(
		    {RowVisibilityTableName(kind.kind), {"branch_id", "row_branch_id"}, {"end_snapshot", "row_snapshot"}});
		BranchKeyedTable row_table {RowTableName(kind.kind), {"branch_id"}, {"begin_snapshot"}};
		if (kind.kind == "snapshot_tag") {
			// a tag also names the branch of the snapshot it tags
			row_table.branch_columns.push_back("snapshot_branch_id");
			row_table.snapshot_columns.push_back("snapshot_id");
		}
		tables.push_back(std::move(row_table));
	}
	tables.push_back(
	    {RowVisibilityTableName("inlined_data"), {"branch_id", "row_branch_id"}, {"end_snapshot", "row_snapshot"}});
	tables.push_back({"ducklake_schema_versions", {"branch_id"}, {"begin_snapshot"}});
	tables.push_back({"ducklake_snapshot_remap", {"branch_id"}, {}});
	tables.push_back({"ducklake_inlined_data_tables", {"branch_id"}, {}});
	tables.push_back({"ducklake_snapshot_changes", {"branch_id"}, {"snapshot_id"}});
	tables.push_back({"ducklake_snapshot", {"branch_id"}, {"snapshot_id"}});
	tables.push_back({"ducklake_branch", {"branch_id"}, {}});
	return tables;
}

string DuckLakeMetadataManager::WriteBranchChanges(const vector<DuckLakeBranchInfo> &created, idx_t first_branch_id,
                                                   const set<idx_t> &deleted, const set<idx_t> &retired,
                                                   const DuckLakeInlinedTables &inlined_tables,
                                                   const std::function<string(const string &)> &bounded_lock_wait_sql) {
	string result;
	for (auto &branch_id : retired) {
		// a retired branch keeps its rows and loses its name, a named branch continues from it
		result += StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_branch SET branch_name = NULL "
		                             "WHERE branch_id = %llu;\n",
		                             branch_id);
	}
	if (!deleted.empty()) {
		// every catalog that reaches 2.0 carries the prefixed names of 1.1
		DuckLakeInlinedColNames col_names(true);
		for (auto &branch_id : deleted) {
			auto registered = inlined_tables.branch_payloads.find(branch_id);
			if (registered != inlined_tables.branch_payloads.end()) {
				// the snapshots go first, an open expiry of the branch holds them and takes its tables at the commit
				result += StringUtil::Format(
				    "DELETE FROM {METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = %llu;\n", branch_id);
				// the tables the branch registered go next, a commit of the branch takes its table ahead of its key
				string drops;
				for (auto &table : registered->second) {
					drops += StringUtil::Format("DROP TABLE IF EXISTS {METADATA_CATALOG}.%s;\n", table);
				}
				result += bounded_lock_wait_sql(drops);
			}
			for (auto &table : inlined_tables.payloads) {
				result += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE %s = %llu;\n", table,
				                             col_names.branch_id, branch_id);
			}
			for (auto &table : inlined_tables.deletion_tables) {
				result +=
				    StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE branch_id = %llu;\n", table, branch_id);
			}
			for (auto &table : BranchKeyedTables()) {
				if (table.table == "ducklake_snapshot_changes") {
					// the changes rows of the branch stay, a commit that read an older head fails on one of them
					continue;
				}
				vector<string> filters;
				for (auto &column : table.branch_columns) {
					filters.push_back(StringUtil::Format("%s = %llu", column, branch_id));
				}
				result += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE %s;\n", table.table,
				                             StringUtil::Join(filters, " OR "));
			}
		}
		// the ends of the tags of other branches that named a snapshot of a deleted branch
		result += DeleteOrphanRowEndsSql(RowKind("snapshot_tag")) + "\n";
	}
	for (idx_t i = 0; i < created.size(); i++) {
		auto &branch = created[i];
		result += StringUtil::Format("INSERT INTO {METADATA_CATALOG}.ducklake_branch (branch_id, branch_name, "
		                             "parent_id, parent_branch_snapshot) VALUES (%llu, %s, %llu, %llu);\n",
		                             first_branch_id + i, SQLString(branch.name), branch.parent_id.GetIndex(),
		                             branch.parent_branch_snapshot.GetIndex());
	}
	return result;
}

string DuckLakeMetadataManager::WriteDroppedBranchKeys(const map<idx_t, idx_t> &dropped_keys) {
	string result;
	for (auto &dropped : dropped_keys) {
		// the row takes the next snapshot key of the branch, a commit that read the same head fails on it
		result += StringUtil::Format("INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes (snapshot_id, "
		                             "branch_id) VALUES (%llu, %llu);\n",
		                             dropped.second, dropped.first);
	}
	return result;
}

string DuckLakeMetadataManager::BranchHeadQuery(const DuckLakeBranchChain &rows) {
	return StringUtil::Format("SELECT MAX(snapshot_id), MAX(schema_version) FROM {METADATA_CATALOG}.ducklake_snapshot "
	                          "WHERE %s;",
	                          ChainConjunct(rows, "", "snapshot_id"));
}

vector<string> DuckLakeMetadataManager::BranchInlinedRowsQueries(const vector<Identifier> &payloads,
                                                                 const DuckLakeBranchSegment &rows) {
	// every catalog that reaches 2.0 carries the prefixed names of 1.1
	DuckLakeInlinedColNames col_names(true);
	auto row_filter = StringUtil::Format("%s = %llu", col_names.branch_id, rows.branch_id);
	if (rows.last_snapshot.IsValid()) {
		// a reset undid the rows above the last snapshot, they go with the old row of the branch
		row_filter += StringUtil::Format(" AND %s <= %llu", col_names.begin_snapshot, rows.last_snapshot.GetIndex());
	}
	vector<string> queries;
	vector<string> probes;
	for (auto &table : payloads) {
		probes.push_back(
		    StringUtil::Format("EXISTS (SELECT 1 FROM {METADATA_CATALOG}.%s WHERE %s)", table, row_filter));
		// a statement over every table of a large catalog passes the expression depth of SQLite
		if (probes.size() == 200) {
			queries.push_back("SELECT " + StringUtil::Join(probes, " OR ") + ";");
			probes.clear();
		}
	}
	if (!probes.empty()) {
		queries.push_back("SELECT " + StringUtil::Join(probes, " OR ") + ";");
	}
	return queries;
}

string DuckLakeMetadataManager::MergedInlinedTableProbe(const Identifier &table_name, idx_t branch_id, idx_t fork) {
	DuckLakeInlinedColNames col_names(true);
	return StringUtil::Format("SELECT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.%s), EXISTS (SELECT 1 FROM "
	                          "{METADATA_CATALOG}.%s WHERE %s IS NULL OR %s <> %llu OR %s IS NULL OR %s <= %llu);",
	                          table_name, table_name, col_names.branch_id, col_names.branch_id, branch_id,
	                          col_names.begin_snapshot, col_names.begin_snapshot, fork);
}

string DuckLakeMetadataManager::MergedInlinedAggregatesQuery(const Identifier &table_name, const string &select_list,
                                                             idx_t branch_id) {
	DuckLakeInlinedColNames col_names(true);
	return StringUtil::Format("SELECT %s FROM {METADATA_CATALOG}.%s WHERE %s = %llu;", select_list, table_name,
	                          col_names.branch_id, branch_id);
}

string DuckLakeMetadataManager::LiveDataFileCountQuery(TableIndex table_id) {
	return StringUtil::Format("SELECT COUNT(*) FROM %s data WHERE data.table_id = %d AND data.end_snapshot IS NULL;",
	                          DataFileSource(true, "{METADATA_CATALOG}", table_id.index), table_id.index);
}

DuckLakeBranchMerge DuckLakeMetadataManager::NewBranchMerge(const vector<DuckLakeBranchInfo> &branches,
                                                            const DuckLakeBranchInfo &branch) {
	DuckLakeBranchMerge merge;
	merge.branch = branch;
	auto chain = DuckLakeBranchChain::Resolve(branches, branch.branch_id);
	// a branch without a snapshot of its own ends at the snapshot it continues from
	merge.head = branch.parent_branch_snapshot.GetIndex();
	// the target is the nearest row below the branch that holds a name
	auto &target = *DuckLakeBranchChain::FindNamedParent(branches, branch);
	merge.target_name = target.name;
	merge.source = chain.Above(target.branch_id);
	// the commits a reset kept lie on rows without a name, the oldest of them continues from the target
	auto &oldest = *DuckLakeBranchChain::FindBranch(branches, merge.source.Segments()[0].branch_id);
	merge.branch.parent_id = oldest.parent_id;
	merge.branch.parent_branch_snapshot = oldest.parent_branch_snapshot;
	// by default the rows move to the branch the source continues from
	merge.moved_to = oldest.parent_id.GetIndex();
	return merge;
}

void DuckLakeMetadataManager::ReadBranchHead(DuckLakeBranchMerge &merge, QueryResult &result) {
	for (auto &row : result) {
		if (row.IsNull(0)) {
			continue;
		}
		merge.head = row.GetValue<idx_t>(0);
		merge.schema_version = row.GetValue<idx_t>(1);
	}
}

DuckLakeBranchMerge DuckLakeMetadataManager::LoadBranchMerge(const vector<DuckLakeBranchInfo> &branches,
                                                             const DuckLakeBranchInfo &branch) {
	auto merge = NewBranchMerge(branches, branch);
	auto result = Query(BranchHeadQuery(merge.source));
	result->ThrowIfError("Failed to get the newest snapshot of a branch from DuckLake: ");
	ReadBranchHead(merge, *result);
	return merge;
}

string DuckLakeMetadataManager::UnmergedKeptFilesQuery(const DuckLakeBranchChain &rows,
                                                       const map<idx_t, idx_t> &next_file_ids) {
	auto kept_files = [&](const char *id_column) {
		vector<string> arms;
		for (auto &kept : rows.Segments()) {
			if (!kept.last_snapshot.IsValid()) {
				continue;
			}
			auto cap = kept.last_snapshot.GetIndex();
			// a file names the newest date it holds, one without that name counts when it was written behind the cap
			// a deletion vector without a footer holds the date of its event alone
			arms.push_back(StringUtil::Format("(event.branch_id = %llu AND event.snapshot_id <= %llu AND "
			                                  "(file.partial_max > %llu OR (file.partial_max IS NULL AND file.%s >= "
			                                  "%llu)))",
			                                  kept.branch_id, cap, cap, id_column, next_file_ids.at(kept.branch_id)));
		}
		return StringUtil::Join(arms, " OR ");
	};
	return StringUtil::Format(R"(
SELECT 'undone', COUNT(*)
FROM {METADATA_CATALOG}.ducklake_file_visibility event
JOIN {METADATA_CATALOG}.ducklake_data_file file ON file.data_file_id = event.data_file_id
WHERE event.is_delete = FALSE AND (%s)
UNION ALL
SELECT 'undone', COUNT(*)
FROM {METADATA_CATALOG}.ducklake_delete_file_visibility event
JOIN {METADATA_CATALOG}.ducklake_delete_file file ON file.delete_file_id = event.delete_file_id
WHERE event.is_delete = FALSE AND COALESCE(file.footer_size, 1) > 0 AND (%s)
UNION ALL
SELECT 'replaced', COUNT(*)
FROM (SELECT file.data_file_id
      FROM {METADATA_CATALOG}.ducklake_delete_file_visibility event
      JOIN {METADATA_CATALOG}.ducklake_delete_file file ON file.delete_file_id = event.delete_file_id
      WHERE event.is_delete = FALSE AND %s
      GROUP BY file.data_file_id
      HAVING COUNT(*) > 1) deleted_twice;)",
	                          kept_files("data_file_id"), kept_files("delete_file_id"),
	                          ChainConjunct(rows, "event", "snapshot_id"));
}

string DuckLakeMetadataManager::KeptDeletionsUnderDeleteFilesQuery(const Identifier &deletion_table,
                                                                   const DuckLakeBranchChain &rows) {
	return StringUtil::Format(R"(
SELECT COUNT(*)
FROM {METADATA_CATALOG}.%s deletion
WHERE %s AND EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.ducklake_delete_file_visibility event
    JOIN {METADATA_CATALOG}.ducklake_delete_file file ON file.delete_file_id = event.delete_file_id
    WHERE file.data_file_id = deletion.file_id AND event.is_delete = FALSE AND %s > %s
      AND %s);)",
	                          deletion_table, ChainConjunct(rows, "deletion", "begin_snapshot"),
	                          rows.SegmentPosition("event"), rows.SegmentPosition("deletion"),
	                          ChainConjunct(rows, "event", "snapshot_id"));
}

string DuckLakeMetadataManager::FoldKeptCommitsSql(const DuckLakeBranchMerge &merge) {
	string result;
	for (auto &kept : merge.source.Segments()) {
		if (!kept.last_snapshot.IsValid()) {
			continue;
		}
		for (auto &table : BranchKeyedTables()) {
			if (table.table == "ducklake_snapshot_changes") {
				// the changes rows hold the snapshot keys of the old row, which stay as after a drop
				continue;
			}
			for (idx_t i = 0; i < table.snapshot_columns.size(); i++) {
				auto &column = table.branch_columns[i];
				result +=
				    StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET %s = %llu WHERE %s = %llu AND %s <= %llu;\n",
				                       table.table, column, merge.branch.branch_id, column, kept.branch_id,
				                       table.snapshot_columns[i], kept.last_snapshot.GetIndex());
			}
		}
	}
	return result;
}

string DuckLakeMetadataManager::FoldKeptInlinedDeletionsSql(const DuckLakeBranchMerge &merge,
                                                            const DuckLakeInlinedTables &inlined_tables) {
	string result;
	for (auto &kept : merge.source.Segments()) {
		if (!kept.last_snapshot.IsValid()) {
			continue;
		}
		for (auto &table : inlined_tables.deletion_tables) {
			result += StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET branch_id = %llu WHERE branch_id = %llu AND "
			                             "begin_snapshot <= %llu;\n",
			                             table, merge.branch.branch_id, kept.branch_id, kept.last_snapshot.GetIndex());
		}
	}
	return result;
}

string DuckLakeMetadataManager::BranchChangesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot, idx_t head) {
	return StringUtil::Format("SELECT snapshot_id, changes_made FROM {METADATA_CATALOG}.ducklake_snapshot_changes "
	                          "WHERE %s AND snapshot_id > %llu AND snapshot_id <= %llu ORDER BY "
	                          "snapshot_id;",
	                          ChainConjunct(rows, "", "snapshot_id"), after_snapshot, head);
}

vector<DuckLakeMergedSnapshot> DuckLakeMetadataManager::ReadMergedSnapshots(QueryResult &result, idx_t offset) {
	vector<DuckLakeMergedSnapshot> snapshots;
	for (auto &row : result) {
		DuckLakeMergedSnapshot snapshot;
		snapshot.source_snapshot = row.GetValue<idx_t>(0);
		// a snapshot lands as far above its id as the target has moved since the fork
		snapshot.snapshot = snapshot.source_snapshot + offset;
		if (!row.IsNull(1)) {
			snapshot.changes_made = row.GetValue<string>(1);
		}
		snapshots.push_back(std::move(snapshot));
	}
	return snapshots;
}

string DuckLakeMetadataManager::MergedDeleteFilesQuery(const DuckLakeBranchChain &rows, idx_t target) {
	// a reset branch can end a file of a commit its reset kept, the end then lies on a newer row of the chain
	auto own_end = rows.Segments().size() > 1 ? ChainConjunct(rows, "own_end", "snapshot_id")
	                                          : string("own_end.branch_id = own.branch_id");
	return StringUtil::Format(R"(
SELECT own.delete_file_id, own_file.table_id, own_file.data_file_id, own.snapshot_id,
       theirs.delete_file_id, theirs.path, theirs.path_is_relative, theirs.snapshot_id,
       own_file.path, own_file.partial_max, own_file.path_is_relative, own_file.format, own_file.file_size_bytes,
       own_file.footer_size, own_file.encryption_key, own_data.path, own_data.path_is_relative, own_data.table_id,
       own_end.snapshot_id
FROM {METADATA_CATALOG}.ducklake_delete_file_visibility own
JOIN {METADATA_CATALOG}.ducklake_delete_file own_file ON own_file.delete_file_id = own.delete_file_id
JOIN {METADATA_CATALOG}.ducklake_data_file own_data ON own_data.data_file_id = own_file.data_file_id
LEFT JOIN {METADATA_CATALOG}.ducklake_delete_file_visibility own_end
  ON own_end.delete_file_id = own.delete_file_id AND %s AND own_end.is_delete = TRUE
LEFT JOIN (
    SELECT their_file.delete_file_id, their_file.data_file_id, their_file.path, their_file.path_is_relative,
           their_event.snapshot_id
    FROM {METADATA_CATALOG}.ducklake_delete_file their_file
    JOIN {METADATA_CATALOG}.ducklake_delete_file_visibility their_event
      ON their_event.delete_file_id = their_file.delete_file_id AND their_event.branch_id = %llu
     AND their_event.is_delete = FALSE
    WHERE NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_delete_file_visibility their_end
                      WHERE their_end.delete_file_id = their_file.delete_file_id AND their_end.branch_id = %llu
                        AND their_end.is_delete = TRUE)
) theirs ON theirs.data_file_id = own_file.data_file_id
WHERE %s AND own.is_delete = FALSE
ORDER BY own.delete_file_id;)",
	                          own_end, target, target, ChainConjunct(rows, "own", "snapshot_id"));
}

vector<DuckLakeMergedDeleteFile> DuckLakeMetadataManager::ReadMergedDeleteFiles(QueryResult &result) {
	vector<DuckLakeMergedDeleteFile> files;
	for (auto &row : result) {
		DuckLakeMergedDeleteFile file;
		file.delete_file_id = DataFileIndex(row.GetValue<idx_t>(0));
		file.table_id = TableIndex(row.GetValue<idx_t>(1));
		file.data_file_id = DataFileIndex(row.GetValue<idx_t>(2));
		file.begin_snapshot = row.GetValue<idx_t>(3);
		if (!row.IsNull(4)) {
			file.replaced.delete_file_id = DataFileIndex(row.GetValue<idx_t>(4));
			file.replaced.path = row.GetValue<string>(5);
			file.replaced_path_is_relative = row.GetValue<bool>(6);
			file.replaced_begin_snapshot = row.GetValue<idx_t>(7);
		}
		file.path = row.GetValue<string>(8);
		if (!row.IsNull(9)) {
			file.partial_max = row.GetValue<idx_t>(9);
		}
		file.path_is_relative = row.GetValue<bool>(10);
		if (!row.IsNull(11)) {
			file.format = DeleteFileFormatFromString(row.GetValue<string>(11));
		}
		file.file_size_bytes = row.GetValue<idx_t>(12);
		if (!row.IsNull(13)) {
			file.footer_size = row.GetValue<idx_t>(13);
		}
		ReadEncryptionKey(row, 14, file.encryption_key);
		file.data_file_path = row.GetValue<string>(15);
		file.data_file_path_is_relative = row.GetValue<bool>(16);
		file.data_file_table_id = TableIndex(row.GetValue<idx_t>(17));
		if (!row.IsNull(18)) {
			file.end_snapshot = row.GetValue<idx_t>(18);
		}
		files.push_back(std::move(file));
	}
	return files;
}

string DuckLakeMetadataManager::MoveDeleteFileEndSql(idx_t branch_id, DataFileIndex predecessor,
                                                     DataFileIndex successor) {
	return StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_delete_file_visibility SET delete_file_id = %llu "
	                          "WHERE branch_id = %llu AND delete_file_id = %llu AND is_delete = TRUE;\n",
	                          successor.index, branch_id, predecessor.index);
}

string DuckLakeMetadataManager::MergedInlinedDeletionsQuery(TableIndex table_id, const set<DataFileIndex> &data_files,
                                                            idx_t target, idx_t fork) {
	return StringUtil::Format("SELECT file_id, MIN(begin_snapshot) FROM {METADATA_CATALOG}.%s WHERE branch_id = %llu "
	                          "AND begin_snapshot <= %llu AND file_id IN (%s) GROUP BY file_id;",
	                          InlinedFileDeletionTableName(table_id), target, fork, GenerateIDList(data_files));
}

string DuckLakeMetadataManager::ReplaceMergedDeleteFilesSql(const vector<DuckLakeMergedDeleteFile> &files,
                                                            idx_t branch_id, idx_t target, idx_t fork,
                                                            const string &data_path, const string &separator) {
	vector<DuckLakeOverwrittenDeleteFile> replaced_files;
	vector<DuckLakePath> replaced_paths;
	map<TableIndex, set<DataFileIndex>> folded_deletions;
	string result;
	for (auto &file : files) {
		// the file is visible from the smallest date it carries, as a flush dates its file
		auto begin_snapshot = file.begin_snapshot;
		if (file.replaced_begin_snapshot.IsValid()) {
			begin_snapshot = MinValue(begin_snapshot, file.replaced_begin_snapshot.GetIndex());
			replaced_files.push_back(file.replaced);
			replaced_paths.push_back(GetRelativePath(file.replaced.path, data_path, separator));
		}
		if (file.folded_begin_snapshot.IsValid()) {
			begin_snapshot = MinValue(begin_snapshot, file.folded_begin_snapshot.GetIndex());
			folded_deletions[file.table_id].insert(file.data_file_id);
		}
		if (begin_snapshot == file.begin_snapshot) {
			continue;
		}
		result += StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_delete_file_visibility SET snapshot_id = %llu "
		                             "WHERE branch_id = %llu AND delete_file_id = %llu AND is_delete = FALSE;\n",
		                             begin_snapshot, branch_id, file.delete_file_id.index);
	}
	// a replaced delete file goes as a commit lets the delete file go that it replaces
	result += DeleteOverwrittenDeleteFiles(replaced_files, replaced_paths, true);
	for (auto &entry : folded_deletions) {
		// the target counts a deleted row once, the file of the branch carries these deletions with their dates
		result +=
		    StringUtil::Format("\nDELETE FROM {METADATA_CATALOG}.%s WHERE branch_id = %llu AND begin_snapshot "
		                       "<= %llu AND file_id IN (%s);\n",
		                       InlinedFileDeletionTableName(entry.first), target, fork, GenerateIDList(entry.second));
	}
	return result;
}

string DuckLakeMetadataManager::MergedDataFilesQuery(const DuckLakeBranchChain &rows) {
	return StringUtil::Format(R"(
SELECT event.table_id, event.data_file_id, event.is_delete
FROM {METADATA_CATALOG}.ducklake_file_visibility event
WHERE %s
ORDER BY event.table_id, event.data_file_id;)",
	                          ChainConjunct(rows, "event", "snapshot_id"));
}

string DuckLakeMetadataManager::SnapshotRecordQuery(idx_t branch_id, idx_t snapshot_id) {
	return StringUtil::Format("SELECT schema_version, next_file_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE "
	                          "branch_id = %llu AND snapshot_id = %llu;",
	                          branch_id, snapshot_id);
}

string DuckLakeMetadataManager::SnapshotFileIdsQuery(idx_t branch_id, idx_t after_snapshot) {
	return StringUtil::Format("SELECT snapshot_id, next_file_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE "
	                          "branch_id = %llu AND snapshot_id > %llu ORDER BY snapshot_id ASC;",
	                          branch_id, after_snapshot);
}

string DuckLakeMetadataManager::MergedDatedDataFilesQuery(const DuckLakeBranchChain &rows) {
	return StringUtil::Format(R"(
SELECT file.data_file_id, file.table_id, file.path, file.path_is_relative, event.snapshot_id, file.file_size_bytes,
       file.footer_size, file.encryption_key,
       (SELECT MIN(tbl.schema_id) FROM {METADATA_CATALOG}.ducklake_table tbl WHERE tbl.table_id = file.table_id)
FROM {METADATA_CATALOG}.ducklake_file_visibility event
JOIN {METADATA_CATALOG}.ducklake_data_file file ON file.data_file_id = event.data_file_id
WHERE %s AND event.is_delete = FALSE AND file.partial_max IS NOT NULL
ORDER BY file.data_file_id;)",
	                          ChainConjunct(rows, "event", "snapshot_id"));
}

string DuckLakeMetadataManager::MergedVariantColumnsQuery(const DuckLakeBranchChain &rows) {
	return StringUtil::Format(R"(
SELECT DISTINCT stats.data_file_id, stats.column_id
FROM {METADATA_CATALOG}.ducklake_file_variant_stats stats
JOIN {METADATA_CATALOG}.ducklake_file_visibility event ON event.data_file_id = stats.data_file_id
JOIN {METADATA_CATALOG}.ducklake_data_file file ON file.data_file_id = stats.data_file_id
WHERE %s AND event.is_delete = FALSE AND file.partial_max IS NOT NULL;)",
	                          ChainConjunct(rows, "event", "snapshot_id"));
}

string DuckLakeMetadataManager::MergedVersionTextsQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot) {
	auto own = ChainConjunct(rows, "", "begin_snapshot");
	auto own_macros = ChainConjunct(rows, "m", "begin_snapshot");
	return StringUtil::Format(R"(
SELECT 'view', view_name, sql FROM {METADATA_CATALOG}.ducklake_view
WHERE %s AND begin_snapshot > %llu
UNION ALL
SELECT 'macro', m.macro_name, i.sql FROM {METADATA_CATALOG}.ducklake_macro m
JOIN {METADATA_CATALOG}.ducklake_macro_impl i ON i.macro_id = m.macro_id
WHERE %s AND m.begin_snapshot > %llu
UNION ALL
SELECT 'parameter default of macro', m.macro_name, p.default_value FROM {METADATA_CATALOG}.ducklake_macro m
JOIN {METADATA_CATALOG}.ducklake_macro_parameters p ON p.macro_id = m.macro_id
WHERE %s AND m.begin_snapshot > %llu AND p.default_value IS NOT NULL
UNION ALL
SELECT 'default of column', column_name, default_value FROM {METADATA_CATALOG}.ducklake_column
WHERE %s AND begin_snapshot > %llu AND default_value_type = 'expression'
ORDER BY 1, 2;)",
	                          own, after_snapshot, own_macros, after_snapshot, own_macros, after_snapshot, own,
	                          after_snapshot);
}

vector<DuckLakeMergedDataFile> DuckLakeMetadataManager::ReadMergedDatedDataFiles(QueryResult &result) {
	vector<DuckLakeMergedDataFile> files;
	for (auto &row : result) {
		DuckLakeMergedDataFile file;
		file.data_file_id = DataFileIndex(row.GetValue<idx_t>(0));
		file.table_id = TableIndex(row.GetValue<idx_t>(1));
		file.path = row.GetValue<string>(2);
		file.path_is_relative = row.GetValue<bool>(3);
		file.begin_snapshot = row.GetValue<idx_t>(4);
		file.file_size_bytes = row.GetValue<idx_t>(5);
		if (!row.IsNull(6)) {
			file.footer_size = row.GetValue<idx_t>(6);
		}
		ReadEncryptionKey(row, 7, file.encryption_key);
		if (!row.IsNull(8)) {
			file.schema_id = SchemaIndex(row.GetValue<idx_t>(8));
		}
		files.push_back(std::move(file));
	}
	return files;
}

string DuckLakeMetadataManager::MergedVersionRowsQuery(const string &table, const string &id_column,
                                                       const DuckLakeBranchChain &rows, idx_t target, idx_t fork) {
	return StringUtil::Format("SELECT %s, begin_snapshot, branch_id FROM {METADATA_CATALOG}.%s WHERE %s OR "
	                          "(branch_id = %llu AND begin_snapshot > %llu);",
	                          id_column, table, ChainConjunct(rows, "", "begin_snapshot"), target, fork);
}

string DuckLakeMetadataManager::MergedNotNullColumnsQuery(const DuckLakeBranchChain &rows) {
	// the version a column row replaced is the one whose end the same commit wrote
	return StringUtil::Format(R"(
SELECT DISTINCT fresh.table_id, fresh.begin_snapshot
FROM {METADATA_CATALOG}.ducklake_column fresh
JOIN {METADATA_CATALOG}.ducklake_column_visibility ended
  ON ended.branch_id = fresh.branch_id AND ended.end_snapshot = fresh.begin_snapshot
 AND ended.table_id = fresh.table_id AND ended.column_id = fresh.column_id
JOIN {METADATA_CATALOG}.ducklake_column replaced
  ON replaced.table_id = ended.table_id AND replaced.column_id = ended.column_id
 AND replaced.branch_id = ended.row_branch_id AND replaced.begin_snapshot = ended.row_snapshot
WHERE %s AND fresh.nulls_allowed = FALSE AND COALESCE(replaced.nulls_allowed, TRUE);)",
	                          ChainConjunct(rows, "fresh", "begin_snapshot"));
}

string DuckLakeMetadataManager::TargetNotNullColumnsQuery(TableIndex table_id, const DuckLakeBranchChain &source,
                                                          const DuckLakeBranchChain &target, idx_t fork, idx_t head) {
	// a file reads a column that main added behind the fork by its initial default
	return StringUtil::Format(R"(
SELECT col.column_name, col.column_type, MIN(added.data_file_id),
       MIN(CASE WHEN COALESCE(stats.null_count, 1) > 0 THEN added.data_file_id END)
FROM {METADATA_CATALOG}.ducklake_column col
JOIN {METADATA_CATALOG}.ducklake_file_visibility added ON added.table_id = col.table_id
LEFT JOIN (
	SELECT col.column_id, col.nulls_allowed FROM {METADATA_CATALOG}.ducklake_column col WHERE col.table_id = %d AND %s
) forked ON forked.column_id = col.column_id
LEFT JOIN {METADATA_CATALOG}.ducklake_file_column_stats stats
    ON stats.data_file_id = added.data_file_id AND stats.table_id = col.table_id AND stats.column_id = col.column_id
WHERE col.table_id = %d AND col.parent_column IS NULL AND col.nulls_allowed = FALSE AND %s
  AND %s AND added.is_delete = FALSE AND COALESCE(forked.nulls_allowed, col.initial_default IS NULL)
GROUP BY col.column_order, col.column_name, col.column_type
ORDER BY col.column_order ASC;)",
	                          table_id.index, RowVisibility(target, "col", RowKind("column"), to_string(fork)),
	                          table_id.index, RowVisibility(target, "col", RowKind("column"), to_string(head)),
	                          ChainConjunct(source, "added", "snapshot_id"));
}

string DuckLakeMetadataManager::TargetRetypedColumnsQuery(TableIndex table_id, const DuckLakeBranchChain &target,
                                                          idx_t fork, idx_t head) {
	return StringUtil::Format(R"(
SELECT col.column_id, forked.column_type, col.column_type
FROM {METADATA_CATALOG}.ducklake_column col
JOIN {METADATA_CATALOG}.ducklake_column forked ON forked.table_id = col.table_id AND forked.column_id = col.column_id
WHERE col.table_id = %d AND forked.column_type <> col.column_type AND %s AND %s;)",
	                          table_id.index, RowVisibility(target, "col", RowKind("column"), to_string(head)),
	                          RowVisibility(target, "forked", RowKind("column"), to_string(fork)));
}

string DuckLakeMetadataManager::ClearMergedBoundsSql(const DuckLakeBranchMerge &merge) {
	auto column_pairs = WriteColumnIdPairs(merge.target_altered_tables);
	if (column_pairs.empty()) {
		return string();
	}
	return StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_file_column_stats SET min_value = NULL, "
	                          "max_value = NULL WHERE (table_id, column_id) IN (%s) AND data_file_id IN (SELECT "
	                          "data_file_id FROM {METADATA_CATALOG}.ducklake_file_visibility WHERE is_delete = FALSE "
	                          "AND %s);\n",
	                          column_pairs, ChainConjunct(merge.source, "", "snapshot_id"));
}

string DuckLakeMetadataManager::MergedInlinedRowEndsQuery(const DuckLakeBranchChain &rows) {
	return StringUtil::Format(
	    "SELECT DISTINCT table_id, end_snapshot, row_branch_id FROM {METADATA_CATALOG}.%s WHERE %s;",
	    RowVisibilityTableName("inlined_data"), ChainConjunct(rows, "", "end_snapshot"));
}

string DuckLakeMetadataManager::SchemaPathsQuery() {
	return "SELECT schema_id, schema_name, parent_schema_id FROM {METADATA_CATALOG}.ducklake_schema;";
}

map<SchemaIndex, string> DuckLakeMetadataManager::ReadSchemaKeys(QueryResult &result) {
	map<SchemaIndex, pair<string, optional_idx>> schemas;
	for (auto &row : result) {
		optional_idx parent;
		if (!row.IsNull(2)) {
			parent = row.GetValue<idx_t>(2);
		}
		schemas[SchemaIndex(row.GetValue<idx_t>(0))] =
		    make_pair(SQLQuotedIdentifier::ToString(row.GetValue<Identifier>(1)), parent);
	}
	map<SchemaIndex, string> keys;
	for (auto &entry : schemas) {
		auto key = entry.second.first;
		auto parent = entry.second.second;
		// a schema lies at most as deep as there are schemas
		for (idx_t depth = 0; parent.IsValid() && depth < schemas.size(); depth++) {
			auto parent_entry = schemas.find(SchemaIndex(parent.GetIndex()));
			if (parent_entry == schemas.end()) {
				break;
			}
			key = parent_entry->second.first + "." + key;
			parent = parent_entry->second.second;
		}
		keys[entry.first] = std::move(key);
	}
	return keys;
}

map<SchemaIndex, string> DuckLakeMetadataManager::LoadSchemaKeys() {
	auto result = Query(SchemaPathsQuery());
	result->ThrowIfError("Failed to get the schema names of a branch from DuckLake: ");
	return ReadSchemaKeys(*result);
}

string DuckLakeMetadataManager::MergedFileChangesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot,
                                                       idx_t next_file_id) {
	auto events = ChainConjunct(rows, "event", "snapshot_id");
	// a delete file that replaced an older one keeps the add event of the first and names its newest deletion
	return StringUtil::Format(R"(
SELECT file.data_file_id, event.snapshot_id, file.table_id, file.delete_file_id
FROM {METADATA_CATALOG}.ducklake_delete_file_visibility event
JOIN {METADATA_CATALOG}.ducklake_delete_file file ON file.delete_file_id = event.delete_file_id
WHERE %s AND event.is_delete = FALSE
  AND (event.snapshot_id > %llu OR file.delete_file_id >= %llu OR COALESCE(file.partial_max, 0) > %llu)
UNION ALL
SELECT file.data_file_id, file.partial_max, file.table_id, file.delete_file_id
FROM {METADATA_CATALOG}.ducklake_delete_file_visibility event
JOIN {METADATA_CATALOG}.ducklake_delete_file file ON file.delete_file_id = event.delete_file_id
WHERE %s AND event.is_delete = FALSE AND file.partial_max > event.snapshot_id
  AND file.partial_max > %llu
UNION ALL)",
	                          events, after_snapshot, next_file_id, after_snapshot, events, after_snapshot) +
	       EndedDataFilesQuery(rows, after_snapshot);
}

string DuckLakeMetadataManager::EndedDataFilesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot) {
	return StringUtil::Format(R"(
SELECT data_file_id, snapshot_id, table_id, NULL
FROM {METADATA_CATALOG}.ducklake_file_visibility
WHERE %s AND is_delete = TRUE AND snapshot_id > %llu;)",
	                          ChainConjunct(rows, "", "snapshot_id"), after_snapshot);
}

string DuckLakeMetadataManager::EndedLaterRowFilesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot) {
	return StringUtil::Format(R"(
SELECT ended.data_file_id, ended.snapshot_id
FROM {METADATA_CATALOG}.ducklake_file_visibility ended
JOIN {METADATA_CATALOG}.ducklake_file_visibility added
    ON added.data_file_id = ended.data_file_id AND added.is_delete = FALSE
JOIN {METADATA_CATALOG}.ducklake_data_file file ON file.data_file_id = ended.data_file_id
WHERE %s AND ended.is_delete = TRUE AND ended.snapshot_id > %llu
  AND NOT %s AND file.partial_max > %llu;)",
	                          ChainConjunct(rows, "ended", "snapshot_id"), after_snapshot,
	                          ChainConjunct(rows, "added", "snapshot_id"), after_snapshot);
}

string DuckLakeMetadataManager::MergedInlinedFileChangesQuery(const Identifier &deletion_table,
                                                              const DuckLakeBranchChain &rows, idx_t after_snapshot) {
	return StringUtil::Format("SELECT DISTINCT file_id, begin_snapshot FROM {METADATA_CATALOG}.%s WHERE %s AND "
	                          "begin_snapshot > %llu ORDER BY begin_snapshot DESC;",
	                          deletion_table, ChainConjunct(rows, "", "begin_snapshot"), after_snapshot);
}

static string SQLStringOrNull(const string &str) {
	if (str.empty()) {
		return "NULL";
	}
	return SQLString::ToString(str);
}

//! The assignment that moves a snapshot column of a merged branch, a snapshot the two branches share stays
static string MovedSnapshotColumn(const string &column, const DuckLakeBranchMerge &merge) {
	if (merge.snapshot_offset == 0) {
		return string();
	}
	return StringUtil::Format(", %s = CASE WHEN %s > %llu THEN %s + %llu ELSE %s END", column, column,
	                          merge.branch.parent_branch_snapshot.GetIndex(), column, merge.snapshot_offset, column);
}

string DuckLakeMetadataManager::RecordMergedSnapshotsSql(const DuckLakeBranchMerge &merge) {
	return StringUtil::Format(
	    "INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_remap (branch_id, merge_snapshot_id, old_branch_id, "
	    "old_snapshot_id, new_snapshot_id) SELECT %llu, {SNAPSHOT_ID}, branch_id, snapshot_id, snapshot_id + %llu FROM "
	    "{METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = %llu;\n",
	    merge.moved_to, merge.snapshot_offset, merge.branch.branch_id);
}

string DuckLakeMetadataManager::MoveBranchSnapshotsSql(const DuckLakeBranchMerge &merge) {
	auto source = merge.branch.branch_id;
	string moved;
	if (merge.snapshot_offset > 0) {
		// the snapshots land above what the target committed since the fork, in its schema versions
		moved = StringUtil::Format(", snapshot_id = snapshot_id + %llu, schema_version = schema_version + %llu",
		                           merge.snapshot_offset, merge.schema_version_offset);
	}
	// the snapshots stand where they land from the commit on, so they take the time and the next ids of the commit
	return StringUtil::Format(
	    "UPDATE {METADATA_CATALOG}.ducklake_snapshot SET branch_id = %llu%s, next_catalog_id = {NEXT_CATALOG_ID}, "
	    "next_file_id = {NEXT_FILE_ID}, snapshot_time = (SELECT snapshot_time FROM "
	    "{METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = {BRANCH_ID} AND snapshot_id = {SNAPSHOT_ID}) WHERE "
	    "branch_id = %llu;\n",
	    merge.moved_to, moved, source);
}

string DuckLakeMetadataManager::MoveBranchRowsSql(const DuckLakeBranchMerge &merge,
                                                  const DuckLakeInlinedTables &inlined_tables) {
	auto source = merge.branch.branch_id;
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	string result;
	for (auto &table : inlined_tables.deletion_tables) {
		result += StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET branch_id = %llu%s WHERE branch_id = %llu;\n",
		                             table, merge.moved_to, MovedSnapshotColumn("begin_snapshot", merge), source);
	}
	for (auto &table : BranchKeyedTables()) {
		if (table.snapshot_columns.empty() || table.table == "ducklake_snapshot") {
			// the snapshot rows moved first, the row of the branch goes with the statements of a drop
			continue;
		}
		if (table.table == "ducklake_snapshot_changes") {
			// the changes rows stay with the branch as after a drop, the branch that takes the rows gets copies
			string moved_snapshot = "snapshot_id";
			if (merge.snapshot_offset > 0) {
				moved_snapshot += StringUtil::Format(" + %llu", merge.snapshot_offset);
			}
			result += StringUtil::Format(
			    "INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes (snapshot_id, changes_made, author, "
			    "commit_message, commit_extra_info, branch_id) SELECT %s, changes_made, author, "
			    "commit_message, commit_extra_info, %llu FROM {METADATA_CATALOG}.ducklake_snapshot_changes WHERE "
			    "%s AND snapshot_id <= %llu;\n",
			    moved_snapshot, merge.moved_to, ChainConjunct(merge.source, "", "snapshot_id"), merge.head);
			continue;
		}
		string moved_version;
		if (table.table == "ducklake_schema_versions" && merge.schema_version_offset > 0) {
			moved_version = StringUtil::Format(", schema_version = schema_version + %llu", merge.schema_version_offset);
		}
		for (idx_t i = 0; i < table.branch_columns.size(); i++) {
			auto &column = table.branch_columns[i];
			result += StringUtil::Format(
			    "UPDATE {METADATA_CATALOG}.%s SET %s = %llu%s%s WHERE %s = %llu;\n", table.table, column,
			    merge.moved_to, MovedSnapshotColumn(table.snapshot_columns[i], merge), moved_version, column, source);
		}
	}
	for (auto &snapshot : merge.snapshots) {
		// the copies name no created branch and no snapshot the branch expired, the taker of the rows never held one
		auto changes_made = SnapshotChangeInformation::WithoutExpiredSnapshots(snapshot.changes_made, fork);
		// the copy of a snapshot still names the tables the merge leaves out
		if (changes_made == snapshot.changes_made && snapshot.resolved_main.empty()) {
			continue;
		}
		// a list without an entry is NULL, an empty text breaks the list a commit reads of several snapshots
		result += StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_snapshot_changes SET changes_made = %s WHERE "
		                             "branch_id = %llu AND snapshot_id = %llu;\n",
		                             SQLStringOrNull(changes_made), merge.moved_to, snapshot.snapshot);
	}
	return result;
}

string DuckLakeMetadataManager::LeaveOutBranchTablesSql(idx_t branch_id, const set<TableIndex> &tables) {
	string result;
	for (auto &event_table : {"ducklake_file_visibility", "ducklake_delete_file_visibility"}) {
		result += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE branch_id = %llu AND table_id IN (%s);\n",
		                             event_table, branch_id, GenerateIDList(tables));
	}
	return result;
}
bool DuckLakeMetadataManager::HasBranches() {
	if (!transaction.GetCatalog().SupportsBranching()) {
		// the branch table only exists from 2.0 on, the probe would abort the metadata transaction
		return false;
	}
	auto result = Query("SELECT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_branch WHERE branch_id <> 0);");
	result->ThrowIfError("Failed to probe the branches of DuckLake: ");
	for (auto &row : *result) {
		return row.GetValue<bool>(0);
	}
	// LCOV_EXCL_START
	return false;
	// LCOV_EXCL_STOP
}

string DuckLakeMetadataManager::GetFirstSchemaUUID() {
	auto result = Query("SELECT schema_uuid::VARCHAR FROM {METADATA_CATALOG}.ducklake_schema WHERE schema_id = 0;");
	result->ThrowIfError("Failed to get the uuid of the first schema from DuckLake: ");
	string schema_uuid;
	for (auto &row : *result) {
		schema_uuid = row.GetValue<string>(0);
	}
	return schema_uuid;
}

vector<DuckLakeBranchChain> DuckLakeMetadataManager::LoadBranchChains() {
	// the clamp of a chain decides how far the branch reads each of its parents
	auto branches = LoadBranches();
	if (!transaction.HasLatestSnapshot() ||
	    !DuckLakeBranchChain::FindBranch(branches, transaction.GetCatalog().AttachedBranchId())) {
		// a transaction that has read its head goes on while its row stands, one that lists first is checked here
		transaction.GetCatalog().VerifyAttachedBranch(branches, true);
	}
	vector<DuckLakeBranchChain> chains;
	for (auto &branch : branches) {
		if (branch.branch_id != 0) {
			chains.push_back(DuckLakeBranchChain::Resolve(branches, branch.branch_id));
		}
	}
	return chains;
}

set<idx_t> DuckLakeMetadataManager::LoadBranchCaps(idx_t branch_id) {
	set<idx_t> caps;
	for (auto &chain : LoadBranchChains()) {
		if (chain.BranchId() == branch_id) {
			continue;
		}
		for (auto &segment : chain.Segments()) {
			if (segment.branch_id == branch_id && segment.last_snapshot.IsValid()) {
				caps.insert(segment.last_snapshot.GetIndex());
			}
		}
	}
	return caps;
}

set<idx_t> DuckLakeMetadataManager::GetBranchProtectedSnapshots(idx_t branch_id, timestamp_tz_t start_time,
                                                                const set<idx_t> &pending_forks,
                                                                const set<pair<idx_t, idx_t>> &parent_forks) {
	set<idx_t> result;
	if (!HasBranches() && pending_forks.empty()) {
		return result;
	}
	// expiries are per branch, it keeps the snapshots other branches continue from and its head
	result = LoadBranchCaps(branch_id);
	result.insert(pending_forks.begin(), pending_forks.end());
	auto query = Query(NewestOwnSnapshotQuery(branch_id));
	query->ThrowIfError("Failed to get branch protected snapshots from DuckLake: ");
	for (auto &row : *query) {
		if (!row.IsNull(0)) {
			result.insert(row.GetValue<idx_t>(0));
		}
	}
	// a tag live in the view of another branch protects the snapshot of the branch it names until its time has passed
	auto cutoff = Value::TIMESTAMPTZ(start_time).ToSQLString();
	vector<string> tagged;
	auto tagged_in_view = [&](const DuckLakeBranchChain &chain, const string &read_snapshot) {
		tagged.push_back(StringUtil::Format(R"(SELECT DISTINCT t.snapshot_id
FROM {METADATA_CATALOG}.ducklake_snapshot_tag t
WHERE t.snapshot_branch_id = %llu AND (t.expires_at IS NULL OR t.expires_at::TIMESTAMPTZ > %s) AND %s)",
		                                    branch_id, cutoff,
		                                    RowVisibility(chain, "t", RowKind("snapshot_tag"), read_snapshot)));
	};
	auto chains = LoadBranchChains();
	for (auto &chain : chains) {
		if (chain.BranchId() == branch_id) {
			continue;
		}
		tagged_in_view(chain, "");
	}
	if (branch_id != 0) {
		// LoadBranchChains excludes main
		tagged_in_view(DuckLakeBranchChain::Main(), "");
	}
	// a branch this transaction creates reads the tags of the attached chain up to the snapshot it continues from
	auto &attached_chain = transaction.GetCatalog().AttachedChain();
	for (auto &fork : pending_forks) {
		tagged_in_view(attached_chain, to_string(fork));
	}
	// one it creates from another branch reads the tags of the chain of that branch up to that snapshot
	for (auto &fork : parent_forks) {
		for (auto &chain : chains) {
			if (chain.BranchId() == fork.first) {
				tagged_in_view(chain, to_string(fork.second));
			}
		}
	}
	if (tagged.empty()) {
		return result;
	}
	auto tags = Query(StringUtil::Join(tagged, "\nUNION ALL\n") + ";");
	tags->ThrowIfError("Failed to get the tagged snapshots of a branch from DuckLake: ");
	for (auto &row : *tags) {
		result.insert(row.GetValue<idx_t>(0));
	}
	return result;
}

void DuckLakeMetadataManager::MigrateV11(bool from_dev1) {
	// the renames of the first batch commit before the copies, so the copies see every commit a rename waited for
	string from_version = from_dev1 ? "2.0-dev1" : "1.1";
	auto probe_layout = [&]() {
		auto probed = ProbeV2_0Layout();
		if (from_dev1) {
			// no probe tells whether a 2.0-dev1 catalog has the key on mapping_id, only a 1.1 catalog is rebuilt
			probed.mapping = V2_0ColumnMapping();
		}
		return probed;
	};
	auto layout = probe_layout();
	VerifyV2_0RowCompanions(layout.rows);
	VerifyV2_0RefusingSteps(layout, from_version);
	auto rename_query = V2_0SnapshotRenameSql(layout.additions) + V2_0ColumnMappingRenameSql(layout.mapping) +
	                    V2_0FileRenameSql(layout.ranges);
	if (!rename_query.empty()) {
		ExecuteMigration(rename_query, false, from_version, "2.0-dev1");
		transaction.ReleaseMetadataTransaction();
		layout = probe_layout();
		// a writer of the previous layout may have inlined rows or written a mapping before the renames fenced it
		VerifyV2_0RefusingSteps(layout, from_version);
	}
	rebuilds_snapshots = !HasMetadataColumn("ducklake_snapshot", "snapshot_id");
	auto migrate_query = V2_0SnapshotAdditionsSql(layout.additions) + V2_0ColumnMappingRebuildSql(layout.mapping) +
	                     V2_0FileEventsSql(layout.ranges) + V2_0RowCompanionsSql(layout.rows) +
	                     V2_0InlinedCompanionSql(layout.inlined);
	migrate_query += V2_0SnapshotRemapSql(layout.remap);
	migrate_query += V2_0LineageColumnsSql(layout.lineage);
	migrate_query += V2_0IdCounterSql(layout.id_counter);
	migrate_query += V2_0ColumnIdCounterSql(layout.column_id_counter);
	migrate_query += "UPDATE {METADATA_CATALOG}.ducklake_metadata SET value = '2.0-dev1' WHERE key = 'version';\n";
	ExecuteMigration(migrate_query, false, from_version, "2.0-dev1");
}

string DuckLakeMetadataManager::VisibilityEventBackfillSql(const string &visibility_table, const string &file_table,
                                                           const string &file_id_column) {
	// a resumed backfill skips the events an earlier attempt wrote
	return StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.%s
SELECT 0, f.table_id, f.%s, f.begin_snapshot, FALSE FROM {METADATA_CATALOG}.%s f
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s v WHERE v.branch_id = 0 AND v.%s = f.%s AND v.is_delete = FALSE);
INSERT INTO {METADATA_CATALOG}.%s
SELECT 0, f.table_id, f.%s, f.end_snapshot, TRUE FROM {METADATA_CATALOG}.%s f
WHERE f.end_snapshot IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s v WHERE v.branch_id = 0 AND v.%s = f.%s AND v.is_delete = TRUE);
)",
	                          visibility_table, file_id_column, file_table, visibility_table, file_id_column,
	                          file_id_column, visibility_table, file_id_column, file_table, visibility_table,
	                          file_id_column, file_id_column);
}

static string RangeTableName(const string &file_table) {
	return file_table + "_ranges";
}

string DuckLakeMetadataManager::V2_0FileRenameSql(const V2_0FileRanges &ranges) {
	// a writer that commits while the rename waits lands in the renamed table, a later one fails by name
	string query;
	for (auto &table : ranges.tables_to_rename) {
		query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", table, RangeTableName(table));
	}
	return query;
}

string DuckLakeMetadataManager::V2_0FileEventsSql(const V2_0FileRanges &ranges) {
	// every statement leaves a state the probes recognize, so the step resumes on a backend that commits each one
	string query = GetFileVisibilityTableStatement(true) + "\n" + GetDeleteFileVisibilityTableStatement(true) + "\n";
	for (auto &table : ranges.tables_to_convert) {
		bool data = table.name == "ducklake_data_file";
		auto range_table = RangeTableName(table.name);
		if (table.has_begin && table.has_end) {
			query += VisibilityEventBackfillSql(data ? "ducklake_file_visibility" : "ducklake_delete_file_visibility",
			                                    range_table, data ? "data_file_id" : "delete_file_id");
		}
		if (table.has_begin) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s DROP COLUMN begin_snapshot;\n", range_table);
		}
		if (table.has_end) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s DROP COLUMN end_snapshot;\n", range_table);
		}
		query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", range_table, table.name);
	}
	return query;
}

DuckLakeMetadataManager::V2_0FileRanges DuckLakeMetadataManager::ProbeV2_0FileRanges() {
	V2_0FileRanges ranges;
	ranges.has_file_visibility = HasMetadataColumn("ducklake_file_visibility", "branch_id");
	ranges.has_delete_file_visibility = HasMetadataColumn("ducklake_delete_file_visibility", "branch_id");
	for (auto &table : {string("ducklake_data_file"), string("ducklake_delete_file")}) {
		if (HasMetadataColumn(table, "begin_snapshot")) {
			ranges.tables_to_rename.push_back(table);
		}
		auto range_table = RangeTableName(table);
		if (HasMetadataColumn(range_table, "table_id")) {
			V2_0RangeTable renamed;
			renamed.name = table;
			renamed.has_begin = HasMetadataColumn(range_table, "begin_snapshot");
			renamed.has_end = HasMetadataColumn(range_table, "end_snapshot");
			ranges.tables_to_convert.push_back(std::move(renamed));
		}
	}
	return ranges;
}

bool DuckLakeMetadataManager::V2_0RowCompanion::Incomplete() const {
	// the rename of the companion into place is the last statement of a kind, the birth branch is probed on its own
	return present && (!has_branch_column || !has_companion || has_pending);
}

bool DuckLakeMetadataManager::V2_0RowCompanions::Incomplete() const {
	for (auto &row : kinds) {
		if (row.Incomplete()) {
			return true;
		}
	}
	return false;
}

DuckLakeMetadataManager::V2_0RowCompanions DuckLakeMetadataManager::ProbeV2_0RowCompanions() {
	V2_0RowCompanions rows;
	for (auto &kind : RowVisibilityKinds()) {
		auto table = RowTableName(kind.kind);
		V2_0RowCompanion row;
		row.kind = kind.kind;
		row.present = HasMetadataColumn(table, "begin_snapshot");
		row.has_branch_column = HasMetadataColumn(table, "branch_id");
		row.has_pending = HasMetadataColumn(PendingRowVisibilityTableName(kind.kind), "branch_id");
		row.has_companion = HasMetadataColumn(RowVisibilityTableName(kind.kind), "branch_id");
		row.has_end_column = HasMetadataColumn(table, "end_snapshot");
		row.has_fenced_end_column = HasMetadataColumn(table, FencedEndColumn());
		if (!row.present && kind.kind == "snapshot_tag") {
			// the snapshot tag step creates the table in its 2.0 shape before this step, which adds its companion
			row.present = true;
			row.has_branch_column = true;
			row.created_by_migration = true;
		}
		rows.kinds.push_back(std::move(row));
	}
	return rows;
}

void DuckLakeMetadataManager::VerifyV2_0RowCompanions(const V2_0RowCompanions &rows) {
	// without the end column only a companion holds the ends, so a missing one is created for an empty table alone
	for (auto &row : rows.kinds) {
		if (!row.present || row.created_by_migration || row.has_end_column || row.has_fenced_end_column ||
		    row.has_companion || row.has_pending) {
			continue;
		}
		auto table = RowTableName(row.kind);
		if (TableHasRows(table)) {
			throw InvalidInputException("Cannot migrate this DuckLake catalog: the end snapshots of the %s rows were "
			                            "dropped and the end rows that replaced them are missing",
			                            table);
		}
	}
}

bool DuckLakeMetadataManager::TableHasRows(const string &table) {
	auto probe =
	    Query(StringUtil::Format("SELECT COUNT(*) FROM (SELECT 1 FROM {METADATA_CATALOG}.%s LIMIT 1) t", table));
	probe->ThrowIfError("Failed to probe the rows of " + table + " in DuckLake: ");
	for (auto &row : *probe) {
		return row.GetValue<int64_t>(0) > 0;
	}
	// LCOV_EXCL_START
	return false;
	// LCOV_EXCL_STOP
}

string DuckLakeMetadataManager::RowCompanionRenameSql(const string &kind) const {
	return StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", PendingRowVisibilityTableName(kind),
	                          RowVisibilityTableName(kind));
}

//! Adds the branch column unless the table has it and fills the rows, since a SQLite catalog drops the default
static string BranchColumnSql(const string &table, const string &column, bool has_column) {
	string query;
	if (!has_column) {
		query +=
		    StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s ADD COLUMN %s BIGINT DEFAULT 0;\n", table, column);
	}
	return query +
	       StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET %s = 0 WHERE %s IS NULL;\n", table, column, column);
}

string DuckLakeMetadataManager::V2_0RowCompanionsSql(const V2_0RowCompanions &rows) const {
	// every statement leaves a state the probes recognize, so the step resumes on a backend that commits each one
	string query;
	for (auto &row : rows.kinds) {
		if (!row.Incomplete()) {
			continue;
		}
		auto &kind = RowKind(row.kind);
		auto table = RowTableName(kind.kind);
		auto pending = PendingRowVisibilityTableName(kind.kind);
		query += BranchColumnSql(table, "branch_id", row.has_branch_column);
		if (row.has_companion && !row.has_pending) {
			// the final companion stands, the kind lacked its birth branch alone
			continue;
		}
		// the companion fills under its pending name, the rename into place proves the kind complete
		if (!row.has_pending) {
			query += RowVisibilityTableStatement(kind, pending) + "\n";
		}
		// the end column is renamed away first, so a writer of the previous layout fails instead of ending a row
		// that the backfill has already copied
		if (row.has_end_column) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME COLUMN end_snapshot TO %s;\n", table,
			                            FencedEndColumn());
		}
		if (row.has_end_column || row.has_fenced_end_column) {
			auto fenced = kind;
			fenced.end_column = FencedEndColumn();
			query += V2_0RowEndBackfillSql(fenced, pending);
		}
		query += RowCompanionRenameSql(kind.kind);
	}
	return query;
}

string DuckLakeMetadataManager::V2_0RowEndBackfillSql(const RowVisibilityKind &kind, const string &pending) {
	string query;
	auto table = RowTableName(kind);
	auto &end = kind.end_column;
	if (kind.kind == "column") {
		// the version row that goes may hold the type the column's files were written with, so their bounds are unknown
		for (auto stats_table : {"ducklake_file_column_stats", "ducklake_table_column_stats"}) {
			query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.%s AS stats SET min_value = NULL, max_value = NULL
WHERE EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_column gone
    JOIN {METADATA_CATALOG}.ducklake_column live ON live.table_id = gone.table_id AND live.column_id = gone.column_id
        AND live.begin_snapshot = gone.begin_snapshot
        AND (live.%s IS NULL OR live.%s > live.begin_snapshot)
    WHERE gone.%s = gone.begin_snapshot AND gone.column_type <> live.column_type
        AND gone.table_id = stats.table_id AND gone.column_id = stats.column_id);
)",
			                            stats_table, end, end, end);
		}
	}
	// a row superseded in its birth transaction goes, as an end it would hide the live row of the same birth
	query += StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE %s = begin_snapshot AND EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s live
    WHERE %s AND live.begin_snapshot = %s.begin_snapshot
    AND (live.%s IS NULL OR live.%s > live.begin_snapshot));
)",
	                            table, end, table, KeyMatches(kind, "live", table), table, end, end);
	return query + V2_0EndColumnSql(kind, pending);
}

string DuckLakeMetadataManager::V2_0EndRowsSql(const RowVisibilityKind &kind, const string &companion) {
	// the ranges of main become its end rows, a resumed backfill copies none twice
	return StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.%s
    (branch_id, %s, row_branch_id, row_snapshot, end_snapshot)
SELECT DISTINCT 0, %s, 0, t.%s, t.%s
FROM {METADATA_CATALOG}.%s t
WHERE t.%s IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s e
    WHERE e.branch_id = 0 AND %s AND e.row_branch_id = 0 AND e.row_snapshot = t.%s);
)",
	                          companion, StringUtil::Join(kind.key_columns, ", "), KeyValues(kind, "t"),
	                          kind.begin_column, kind.end_column, RowTableName(kind), kind.end_column, companion,
	                          KeyMatches(kind, "e", "t"), kind.begin_column);
}

string DuckLakeMetadataManager::V2_0EndColumnSql(const RowVisibilityKind &kind, const string &companion) {
	return V2_0EndRowsSql(kind, companion) + StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s DROP COLUMN %s;\n",
	                                                            RowTableName(kind), kind.end_column);
}

DuckLakeMetadataManager::V2_0LineageColumns DuckLakeMetadataManager::ProbeV2_0LineageColumns() {
	V2_0LineageColumns lineage;
	lineage.has_schema_versions_branch = HasMetadataColumn("ducklake_schema_versions", "branch_id");
	// the snapshot tag step creates the table in its 2.0 shape before this step, with the branch of the target
	lineage.has_snapshot_tag_table = HasMetadataColumn("ducklake_snapshot_tag", "tag_name");
	lineage.has_snapshot_tag_target_branch =
	    !lineage.has_snapshot_tag_table || HasMetadataColumn("ducklake_snapshot_tag", "snapshot_branch_id");
	lineage.has_inlined_tables_begin = HasMetadataColumn("ducklake_inlined_data_tables", "begin_snapshot");
	lineage.has_inlined_tables_branch = HasMetadataColumn("ducklake_inlined_data_tables", "branch_id");
	return lineage;
}

string DuckLakeMetadataManager::V2_0LineageColumnsSql(const V2_0LineageColumns &lineage) {
	// the default of the ADD COLUMN fills the rows except on SQLite, where the UPDATE of the batch fills them
	auto query = BranchColumnSql("ducklake_schema_versions", "branch_id", lineage.has_schema_versions_branch);
	if (lineage.has_snapshot_tag_table) {
		query += BranchColumnSql("ducklake_snapshot_tag", "snapshot_branch_id", lineage.has_snapshot_tag_target_branch);
	}
	if (!lineage.has_inlined_tables_begin) {
		query += "ALTER TABLE {METADATA_CATALOG}.ducklake_inlined_data_tables ADD COLUMN begin_snapshot BIGINT;\n";
	}
	// a registration of main begins with the first snapshot of its schema version, its version rows can share a begin
	query += R"(
UPDATE {METADATA_CATALOG}.ducklake_inlined_data_tables AS idt SET begin_snapshot = (
	SELECT MIN(s.snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot s
	WHERE s.branch_id = 0 AND s.schema_version >= idt.schema_version
) WHERE begin_snapshot IS NULL;
)";
	return query + BranchColumnSql("ducklake_inlined_data_tables", "branch_id", lineage.has_inlined_tables_branch);
}

DuckLakeMetadataManager::V2_0IdCounter DuckLakeMetadataManager::ProbeV2_0IdCounter() {
	V2_0IdCounter id_counter;
	id_counter.has_table = HasMetadataColumn("ducklake_id_counter", "next_catalog_id");
	return id_counter;
}

static string PendingCounterTable(const string &table_name) {
	return "{METADATA_CATALOG}." + table_name + "_pending";
}

static string EmptyPendingCounterTable(const string &table_name) {
	return "NOT EXISTS (SELECT 1 FROM " + PendingCounterTable(table_name) + ")";
}

//! Builds a counter table under its pending name from a select and renames it into place, a stopped step starts over
static string PendingCounterTableSql(const string &table_name, const string &rows, const string &seed_rows) {
	const string pending = PendingCounterTable(table_name);
	string query = "DROP TABLE IF EXISTS " + pending + ";\n";
	query += "CREATE TABLE " + pending + " AS " + rows + ";\n";
	// the seed writes the rows a Postgres catalog can lose behind a rolled back attempt of the same process
	query += "INSERT INTO " + pending + " " + seed_rows + ";\n";
	query += "ALTER TABLE " + pending + " RENAME TO " + table_name + ";\n";
	return query;
}

string DuckLakeMetadataManager::V2_0IdCounterSql(const V2_0IdCounter &id_counter) {
	if (id_counter.has_table) {
		return string();
	}
	const string table_name = "ducklake_id_counter";
	const string main_branch = "branch_id = 0";
	auto head_of_main = "SELECT next_catalog_id, next_file_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE " +
	                    main_branch + " AND " + HeadSnapshotFilter(main_branch);
	return PendingCounterTableSql(table_name, head_of_main,
	                              head_of_main + " AND " + EmptyPendingCounterTable(table_name));
}

DuckLakeMetadataManager::V2_0ColumnIdCounter DuckLakeMetadataManager::ProbeV2_0ColumnIdCounter() {
	V2_0ColumnIdCounter column_id_counter;
	column_id_counter.has_table = HasMetadataColumn("ducklake_column_id_counter", "next_column_id");
	return column_id_counter;
}

//! The id behind the highest column id of every table, over its column rows and its file statistics
static string NextColumnIdsSql(const string &alias, const string &filter) {
	return StringUtil::Format(R"(
	SELECT table_id, MAX(column_id) + 1%s
	FROM (
		SELECT table_id, column_id FROM {METADATA_CATALOG}.ducklake_column
		UNION ALL
		SELECT table_id, column_id FROM {METADATA_CATALOG}.ducklake_file_column_stats
	) AS column_ids%s
	GROUP BY table_id
)",
	                          alias, filter);
}

string DuckLakeMetadataManager::V2_0ColumnIdCounterSql(const V2_0ColumnIdCounter &column_id_counter) {
	if (column_id_counter.has_table) {
		return string();
	}
	const string table_name = "ducklake_column_id_counter";
	const string alias = " AS next_column_id";
	return PendingCounterTableSql(table_name, NextColumnIdsSql(alias, string()),
	                              NextColumnIdsSql(alias, " WHERE " + EmptyPendingCounterTable(table_name)));
}

DuckLakeMetadataManager::V2_0SnapshotRemap DuckLakeMetadataManager::ProbeV2_0SnapshotRemap() {
	V2_0SnapshotRemap remap;
	remap.has_table = HasMetadataColumn("ducklake_snapshot_remap", "branch_id");
	return remap;
}

string DuckLakeMetadataManager::V2_0SnapshotRemapSql(const V2_0SnapshotRemap &remap) {
	// the table starts empty, so the statement leaves a state the probe recognizes
	return remap.has_table ? string() : GetSnapshotRemapTableStatement(true) + "\n";
}

bool DuckLakeMetadataManager::V2_0InlinedPayload::Incomplete() const {
	return !present || !has_branch_column || has_end_column;
}

bool DuckLakeMetadataManager::V2_0InlinedCompanion::Incomplete() const {
	if (!has_companion) {
		return true;
	}
	for (auto &payload : payloads) {
		if (payload.Incomplete()) {
			return true;
		}
	}
	for (auto &table : deletion_tables) {
		if (!table.has_branch_column) {
			return true;
		}
	}
	return false;
}

vector<string> DuckLakeMetadataManager::ProbedInlinedDeletionTables() {
	ProbeMetadataSchema();
	vector<string> names;
	if (probed_all_columns) {
		// the deletion tables are not registered, the scan of the schema lists them by their name
		for (auto &entry : probed_columns) {
			if (StringUtil::StartsWith(entry.first, INLINED_DELETION_TABLE_PREFIX)) {
				names.push_back(entry.first);
			}
		}
	} else {
		// LCOV_EXCL_START
		// a catalog that lists no tables holds at most one deletion table per table id
		auto result = Query("SELECT DISTINCT table_id FROM {METADATA_CATALOG}.ducklake_table ORDER BY table_id");
		result->ThrowIfError("Failed to list the tables of DuckLake while probing the inlined deletion tables: ");
		for (auto &row : *result) {
			names.push_back(InlinedFileDeletionTableName(TableIndex(row.GetValue<idx_t>(0))).GetIdentifierName());
		}
		// LCOV_EXCL_STOP
	}
	std::sort(names.begin(), names.end());
	vector<string> tables;
	for (auto &name : names) {
		// a same named table without the snapshot of its rows is left to its reader
		if (HasMetadataColumn(name, "begin_snapshot")) {
			tables.push_back(name);
		}
	}
	return tables;
}

DuckLakeMetadataManager::V2_0InlinedCompanion DuckLakeMetadataManager::ProbeV2_0InlinedCompanion() {
	V2_0InlinedCompanion inlined;
	inlined.has_companion = HasMetadataColumn(RowVisibilityTableName("inlined_data"), "branch_id");
	// every catalog that reaches 2.0 carries the prefixed names of 1.1
	DuckLakeInlinedColNames col_names(true);
	// a branch registers its payloads in the shape of 2.0
	bool has_branch = HasMetadataColumn("ducklake_inlined_data_tables", "branch_id");
	auto payloads = Query(StringUtil::Format("SELECT table_id, table_name FROM {METADATA_CATALOG}."
	                                         "ducklake_inlined_data_tables%s ORDER BY table_name ASC",
	                                         has_branch ? " WHERE branch_id = 0" : ""));
	payloads->ThrowIfError("Failed to list the inlined data tables of DuckLake while probing the layout: ");
	for (auto &row : *payloads) {
		V2_0InlinedPayload payload;
		payload.table_id = row.GetValue<idx_t>(0);
		payload.table = row.GetValue<Identifier>(1);
		auto &name = payload.table.GetIdentifierName();
		payload.present = HasMetadataColumn(name, col_names.begin_snapshot.GetIdentifierName());
		payload.has_branch_column = HasMetadataColumn(name, col_names.branch_id.GetIdentifierName());
		payload.has_end_column = HasMetadataColumn(name, col_names.end_snapshot.GetIdentifierName());
		// the previous layout had no branch column, so one next to the end column is a user column
		payload.has_user_branch_column = payload.has_end_column && payload.has_branch_column;
		inlined.payloads.push_back(std::move(payload));
	}
	for (auto &name : ProbedInlinedDeletionTables()) {
		V2_0InlinedDeletionTable table;
		table.table = Identifier(name);
		table.has_branch_column = HasMetadataColumn(name, "branch_id");
		inlined.deletion_tables.push_back(std::move(table));
	}
	return inlined;
}

//! The table id a deletion table carries in its name
static optional_idx InlinedDeletionTableId(const string &name) {
	auto digits = name.substr(string(DuckLakeMetadataManager::INLINED_DELETION_TABLE_PREFIX).size());
	idx_t table_id;
	if (digits.empty() || digits.find_first_not_of("0123456789") != string::npos ||
	    !TryCast::Operation<string_t, idx_t>(string_t(digits), table_id)) {
		return optional_idx();
	}
	return table_id;
}

string DuckLakeMetadataManager::V2_0InlinedRowsMessage(const string &holder, idx_t table_id) {
	auto catalog_name = transaction.GetCatalog().GetName().GetIdentifierName();
	// a table is live by its open range in 1.x and by its companion once the catalog rows are converted
	string live;
	if (HasMetadataColumn("ducklake_table", "end_snapshot")) {
		live = "tbl.end_snapshot IS NULL";
	} else if (HasMetadataColumn(RowVisibilityTableName("table"), "branch_id")) {
		live = RowVisibility("tbl", RowKind("table"), string());
	}
	string dropped_table;
	if (!live.empty()) {
		auto live_versions = Query(StringUtil::Format(
		    "SELECT COUNT(*) FROM {METADATA_CATALOG}.ducklake_table tbl WHERE tbl.table_id = %d AND %s", table_id,
		    live));
		live_versions->ThrowIfError("Failed to read the table of inlined rows while migrating DuckLake: ");
		bool is_live = true;
		for (auto &row : *live_versions) {
			is_live = row.GetValue<int64_t>(0) > 0;
		}
		if (!is_live) {
			auto names = Query(StringUtil::Format("SELECT table_name FROM {METADATA_CATALOG}.ducklake_table WHERE "
			                                      "table_id = %d ORDER BY begin_snapshot DESC LIMIT 1",
			                                      table_id));
			names->ThrowIfError("Failed to read the table of inlined rows while migrating DuckLake: ");
			for (auto &row : *names) {
				dropped_table = row.GetValue<string>(0);
			}
		}
	}
	if (dropped_table.empty()) {
		return StringUtil::Format("Cannot migrate this DuckLake catalog: %s holds rows and the migration to 2.0 "
		                          "converts no inlined rows. Attach the catalog at its current version, run CALL "
		                          "ducklake_flush_inlined_data('%s') and attach again with the migration",
		                          holder, catalog_name);
	}
	return StringUtil::Format("Cannot migrate this DuckLake catalog: %s holds rows of the dropped table %s, kept for "
	                          "time travel, and the migration to 2.0 converts no inlined rows. Attach the catalog at "
	                          "its current version, expire the snapshots that read the table with "
	                          "ducklake_expire_snapshots and attach again with the migration",
	                          holder, dropped_table);
}

bool DuckLakeMetadataManager::HasListedFileDeletions(const string &deletion_table) {
	// the first batch moves the file table aside under its range name
	auto range_table = RangeTableName("ducklake_data_file");
	auto file_table = HasMetadataColumn(range_table, "data_file_id") ? range_table : "ducklake_data_file";
	auto probe = Query(StringUtil::Format("SELECT COUNT(*) FROM (SELECT 1 FROM {METADATA_CATALOG}.%s d WHERE EXISTS ("
	                                      "SELECT 1 FROM {METADATA_CATALOG}.%s f WHERE f.data_file_id = d.file_id) "
	                                      "LIMIT 1) t",
	                                      deletion_table, file_table));
	probe->ThrowIfError("Failed to probe the rows of " + deletion_table + " in DuckLake: ");
	for (auto &row : *probe) {
		return row.GetValue<int64_t>(0) > 0;
	}
	// LCOV_EXCL_START
	return false;
	// LCOV_EXCL_STOP
}

void DuckLakeMetadataManager::VerifyV2_0InlinedCompanion(const V2_0Layout &layout) {
	auto &inlined = layout.inlined;
	DuckLakeInlinedColNames col_names(true);
	for (auto &payload : inlined.payloads) {
		auto &name = payload.table.GetIdentifierName();
		idx_t schema_version;
		optional_idx branch_id;
		auto named_id = ParseInlinedTableName(name, schema_version, branch_id);
		if (!named_id.IsValid() || branch_id.IsValid() || named_id.GetIndex() != payload.table_id) {
			throw InvalidInputException("Cannot migrate this DuckLake catalog: inlined data table %s is registered "
			                            "for table %d, this build names the inlined data tables "
			                            "ducklake_inlined_data_<table>_<version>",
			                            name, payload.table_id);
		}
		if (!payload.present) {
			continue;
		}
		if (payload.Incomplete() && TableHasRows(name)) {
			throw InvalidInputException(V2_0InlinedRowsMessage("inlined data table " + name, payload.table_id));
		}
		// without the end column only a companion holds the ends, so a payload without one has to be empty
		if (!inlined.has_companion && !payload.has_end_column && TableHasRows(name)) {
			throw InvalidInputException("Cannot migrate this DuckLake catalog: the end snapshots of the inlined rows "
			                            "of %s were dropped and the end rows that replaced them are missing",
			                            name);
		}
		// a 1.0 catalog reserved the three bare names alone, so a user column can be named like the branch column
		if (payload.has_user_branch_column) {
			throw InvalidInputException("Cannot migrate this DuckLake catalog: inlined data table %s has a column %s, "
			                            "which the inlined data tables of 2.0 reserve. Rename the column and call "
			                            "ducklake_flush_inlined_data() before migrating",
			                            name, col_names.branch_id.GetIdentifierName());
		}
	}
	for (auto &table : inlined.deletion_tables) {
		auto &name = table.table.GetIdentifierName();
		// a deletion whose data file left the catalog is unreachable, the step drops it with its table
		if (table.has_branch_column || !HasListedFileDeletions(name)) {
			continue;
		}
		auto table_id = InlinedDeletionTableId(name);
		throw InvalidInputException(
		    V2_0InlinedRowsMessage("inlined deletion table " + name, table_id.IsValid() ? table_id.GetIndex() : 0));
	}
}

string DuckLakeMetadataManager::V2_0InlinedCompanionSql(const V2_0InlinedCompanion &inlined) const {
	// the step converts no rows, a writer creates the payload and the deletion table it needs in the shape of 2.0
	string query;
	for (auto &payload : inlined.payloads) {
		if (!payload.Incomplete()) {
			continue;
		}
		if (payload.present) {
			query += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", payload.table);
		}
		// the registration goes after its table, a stop between the two leaves one the next run removes
		query +=
		    StringUtil::Format("DELETE FROM {METADATA_CATALOG}.ducklake_inlined_data_tables WHERE table_name = %s;\n",
		                       SQLString(payload.table.GetIdentifierName()));
	}
	for (auto &table : inlined.deletion_tables) {
		if (!table.has_branch_column) {
			query += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", table.table);
		}
	}
	// the companion closes the step, the probe of a complete layout binds it
	if (!inlined.has_companion) {
		query += GetInlinedVisibilityTableStatement(RowVisibilityTableName("inlined_data")) + "\n";
	}
	return query;
}

string DuckLakeMetadataManager::V2_0RenameUndoSql(const V2_0Layout &layout) {
	string query;
	for (auto &table : layout.additions.tables_to_rebuild) {
		if (table.has_old && !table.has_table && !table.has_rebuild) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", table.name + "_old",
			                            table.name);
		}
	}
	if (layout.mapping.has_old && !layout.mapping.has_table && !layout.mapping.has_rebuild) {
		query += "ALTER TABLE {METADATA_CATALOG}.ducklake_column_mapping_old RENAME TO ducklake_column_mapping;\n";
	}
	if (layout.ranges.has_file_visibility || layout.ranges.has_delete_file_visibility) {
		return query;
	}
	for (auto &table : layout.ranges.tables_to_convert) {
		if (table.has_begin && table.has_end && !HasMetadataColumn(table.name, "table_id")) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", RangeTableName(table.name),
			                            table.name);
		}
	}
	return query;
}

void DuckLakeMetadataManager::VerifyV2_0RefusingSteps(const V2_0Layout &layout, const string &from_version) {
	try {
		VerifyV2_0InlinedCompanion(layout);
		VerifyV2_0ColumnMapping(layout.mapping);
	} catch (std::exception &) {
		// a writer of the previous layout can commit until the first batch, its rows are flushed at that version
		auto undo_query = V2_0RenameUndoSql(layout);
		if (!undo_query.empty()) {
			ExecuteMigration(undo_query, false, from_version, "2.0-dev1");
			transaction.ReleaseMetadataTransaction();
		}
		throw;
	}
}

//! Takes a snapshot table without its branch key away by name, the first batch of its rebuild
static string SnapshotTableRenameSql(const DuckLakeMetadataManager::V2_0SnapshotTable &table) {
	if ((table.has_table && table.has_branch_column) || table.has_old) {
		// the rebuilt table is in place or the rename is done
		return string();
	}
	string result;
	if (table.has_rebuild) {
		// an older build copied before renaming, its copy may miss a commit
		result += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", table.name + "_rebuild");
	}
	// a writer that commits before the rebuilt table is in place fails, a rebuild does not run against writers
	result += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", table.name, table.name + "_old");
	return result;
}

//! Rebuilds a snapshot table with its branch key from the renamed table and resumes an interrupted rebuild
static string SnapshotTableRebuildSql(const DuckLakeMetadataManager::V2_0SnapshotTable &table) {
	string result;
	auto rebuild_table = table.name + "_rebuild";
	auto old_table = table.name + "_old";
	if (table.has_table && table.has_branch_column) {
		// the rebuilt table is in place, only the leftovers remain
		if (table.has_rebuild) {
			result += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", rebuild_table);
		}
		if (table.has_old) {
			result += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", old_table);
		}
		return result;
	}
	bool changes = table.name == "ducklake_snapshot_changes";
	if (!table.has_rebuild) {
		result += StringUtil::Format("CREATE TABLE {METADATA_CATALOG}.%s(%s);\n", rebuild_table,
		                             changes ? DuckLakeMetadataManager::BranchedSnapshotChangesTableColumns()
		                                     : DuckLakeMetadataManager::BranchedSnapshotTableColumns());
	}
	// a resumed copy skips the rows an earlier attempt copied, nothing changes the renamed table by name
	result += StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.%s
SELECT %s, 0 FROM {METADATA_CATALOG}.%s s
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s r WHERE r.branch_id = 0 AND r.snapshot_id = s.snapshot_id);
ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;
DROP TABLE {METADATA_CATALOG}.%s;
)",
	                             rebuild_table,
	                             changes ? "snapshot_id, changes_made, author, commit_message, commit_extra_info"
	                                     : "snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id",
	                             old_table, rebuild_table, rebuild_table, table.name, old_table);
	return result;
}

string DuckLakeMetadataManager::V2_0SnapshotRenameSql(const V2_0SnapshotAdditions &add) {
	string result;
	for (auto &table : add.tables_to_rebuild) {
		result += SnapshotTableRenameSql(table);
	}
	return result;
}

string DuckLakeMetadataManager::V2_0SnapshotAdditionsSql(const V2_0SnapshotAdditions &add) const {
	string result;
	if (add.snapshot_tag_table) {
		result += GetSnapshotTagTableStatement() + "\n";
	}
	if (add.snapshot_tag_expiry) {
		result += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.ducklake_snapshot_tag ADD COLUMN expires_at %s;\n",
		                             TimestampTzColumnType());
	}
	if (add.branch_table) {
		result += GetBranchTableStatement() + "\n";
	}
	result += GetMainBranchRowStatement() + "\n";
	if (add.scheduled_deletion_file_size) {
		result += "ALTER TABLE {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion ADD COLUMN file_size_bytes "
		          "BIGINT;\n";
	}
	for (auto &table : add.tables_to_rebuild) {
		result += SnapshotTableRebuildSql(table);
	}
	return result;
}

DuckLakeMetadataManager::V2_0SnapshotAdditions DuckLakeMetadataManager::ProbeV2_0SnapshotAdditions() {
	V2_0SnapshotAdditions missing;
	missing.snapshot_tag_table = !HasMetadataColumn("ducklake_snapshot_tag", "tag_name");
	missing.snapshot_tag_expiry =
	    !missing.snapshot_tag_table && !HasMetadataColumn("ducklake_snapshot_tag", "expires_at");
	missing.branch_table = !HasMetadataColumn("ducklake_branch", "branch_id");
	missing.scheduled_deletion_file_size =
	    !HasMetadataColumn("ducklake_files_scheduled_for_deletion", "file_size_bytes");
	for (auto &name : {string("ducklake_snapshot"), string("ducklake_snapshot_changes")}) {
		V2_0SnapshotTable table;
		table.name = name;
		table.has_table = HasMetadataColumn(name, "snapshot_id");
		table.has_branch_column = HasMetadataColumn(name, "branch_id");
		table.has_rebuild = HasMetadataColumn(name + "_rebuild", "branch_id");
		table.has_old = HasMetadataColumn(name + "_old", "snapshot_id");
		// each table rebuilds on its own probes, a missing table reads as a missing branch column
		if (!table.has_branch_column || table.has_rebuild || table.has_old) {
			missing.tables_to_rebuild.push_back(std::move(table));
		}
	}
	return missing;
}

static constexpr const char *COLUMN_MAPPING_TABLE = "ducklake_column_mapping";
static constexpr const char *COLUMN_MAPPING_REBUILD_TABLE = "ducklake_column_mapping_rebuild";
static constexpr const char *COLUMN_MAPPING_OLD_TABLE = "ducklake_column_mapping_old";

DuckLakeMetadataManager::V2_0ColumnMapping DuckLakeMetadataManager::ProbeV2_0ColumnMapping() {
	V2_0ColumnMapping mapping;
	mapping.has_table = HasMetadataColumn(COLUMN_MAPPING_TABLE, "mapping_id");
	mapping.has_rebuild = HasMetadataColumn(COLUMN_MAPPING_REBUILD_TABLE, "mapping_id");
	mapping.has_old = HasMetadataColumn(COLUMN_MAPPING_OLD_TABLE, "mapping_id");
	return mapping;
}

string DuckLakeMetadataManager::V2_0ColumnMappingRenameSql(const V2_0ColumnMapping &mapping) {
	if (!mapping.has_table || mapping.has_old) {
		// nothing to rebuild, or the rename is done
		return string();
	}
	// a writer that commits a mapping before the rebuilt table is in place fails, the copy does not run against writers
	return StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", COLUMN_MAPPING_TABLE,
	                          COLUMN_MAPPING_OLD_TABLE);
}

string DuckLakeMetadataManager::V2_0ColumnMappingRebuildSql(const V2_0ColumnMapping &mapping) {
	if (!mapping.has_old) {
		return string();
	}
	if (mapping.has_table) {
		// the rebuilt table is in place, only the renamed table remains
		return StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;\n", COLUMN_MAPPING_OLD_TABLE);
	}
	string result;
	if (!mapping.has_rebuild) {
		result += StringUtil::Format("CREATE TABLE {METADATA_CATALOG}.%s(%s);\n", COLUMN_MAPPING_REBUILD_TABLE,
		                             KeyedColumnMappingTableColumns());
	}
	// a resumed copy skips the rows an earlier attempt copied, nothing changes the renamed table by name
	result += StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.%s
SELECT mapping_id, table_id, type FROM {METADATA_CATALOG}.%s m
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s r WHERE r.mapping_id = m.mapping_id);
ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;
DROP TABLE {METADATA_CATALOG}.%s;
)",
	                             COLUMN_MAPPING_REBUILD_TABLE, COLUMN_MAPPING_OLD_TABLE, COLUMN_MAPPING_REBUILD_TABLE,
	                             COLUMN_MAPPING_REBUILD_TABLE, COLUMN_MAPPING_TABLE, COLUMN_MAPPING_OLD_TABLE);
	return result;
}

void DuckLakeMetadataManager::VerifyV2_0ColumnMapping(const V2_0ColumnMapping &mapping) {
	if (mapping.has_table == mapping.has_old) {
		// nothing to rebuild, or the rebuilt table is in place
		return;
	}
	auto invalid_mappings =
	    Query(StringUtil::Format(R"(
SELECT mapping_id, STRING_AGG(CAST(table_id AS VARCHAR), ', ' ORDER BY table_id)
FROM {METADATA_CATALOG}.%s
GROUP BY mapping_id HAVING mapping_id IS NULL OR COUNT(*) > 1
ORDER BY mapping_id NULLS FIRST LIMIT 1)",
	                             mapping.has_old ? COLUMN_MAPPING_OLD_TABLE : COLUMN_MAPPING_TABLE));
	invalid_mappings->ThrowIfError("Failed to read the column mappings while migrating DuckLake: ");
	for (auto &row : *invalid_mappings) {
		auto table_ids = row.GetValue<string>(1);
		if (row.IsNull(0)) {
			throw InvalidInputException(
			    "Cannot migrate this DuckLake catalog: ducklake_column_mapping has rows without a mapping_id "
			    "(table_id %s). Attach the catalog with DUCKLAKE_VERSION '1.1' to keep using it without migrating",
			    table_ids);
		}
		throw InvalidInputException(
		    "Cannot migrate this DuckLake catalog: mapping_id %d appears more than once in ducklake_column_mapping "
		    "(table_id %s), so the data files that reference it have no unique name map. Attach the catalog with "
		    "DUCKLAKE_VERSION '1.1' to keep using it without migrating",
		    row.GetValue<int64_t>(0), table_ids);
	}
}

DuckLakeMetadataManager::V2_0Layout DuckLakeMetadataManager::ProbeV2_0Layout() {
	ResetProbedColumns();
	V2_0Layout layout;
	layout.additions = ProbeV2_0SnapshotAdditions();
	layout.mapping = ProbeV2_0ColumnMapping();
	layout.ranges = ProbeV2_0FileRanges();
	layout.rows = ProbeV2_0RowCompanions();
	layout.lineage = ProbeV2_0LineageColumns();
	layout.inlined = ProbeV2_0InlinedCompanion();
	layout.id_counter = ProbeV2_0IdCounter();
	layout.column_id_counter = ProbeV2_0ColumnIdCounter();
	layout.remap = ProbeV2_0SnapshotRemap();
	return layout;
}

string DuckLakeMetadataManager::MissingV2_0Step() {
	// one statement binds the tables and columns of a complete layout, the schema scan serves the other layouts
	vector<std::pair<string, string>> complete_layout {{"ducklake_snapshot", "branch_id"},
	                                                   {"ducklake_snapshot_changes", "branch_id"},
	                                                   {"ducklake_branch", "branch_id"},
	                                                   {"ducklake_snapshot_tag", "tag_name"},
	                                                   {"ducklake_snapshot_tag", "expires_at"},
	                                                   {"ducklake_file_visibility", "branch_id"},
	                                                   {"ducklake_delete_file_visibility", "branch_id"},
	                                                   {"ducklake_data_file", "data_file_id"},
	                                                   {"ducklake_delete_file", "delete_file_id"},
	                                                   {"ducklake_schema_versions", "branch_id"},
	                                                   {"ducklake_snapshot_tag", "snapshot_branch_id"},
	                                                   {"ducklake_inlined_data_tables", "branch_id"},
	                                                   {"ducklake_files_scheduled_for_deletion", "file_size_bytes"}};
	for (auto &kind : RowVisibilityKinds()) {
		// a companion binds under its final name only once the step renamed it into place
		complete_layout.emplace_back(RowTableName(kind.kind), "branch_id");
		complete_layout.emplace_back(RowVisibilityTableName(kind.kind), "branch_id");
	}
	complete_layout.emplace_back(RowVisibilityTableName("inlined_data"), "branch_id");
	complete_layout.emplace_back("ducklake_id_counter", "next_catalog_id");
	complete_layout.emplace_back("ducklake_column_id_counter", "next_column_id");
	complete_layout.emplace_back("ducklake_snapshot_remap", "branch_id");
	if (!Query(ColumnProbeSql(complete_layout))->HasError()) {
		return string();
	}
	auto layout = ProbeV2_0Layout();
	if (layout.additions.snapshot_tag_table) {
		return "the snapshot tag table";
	}
	if (layout.additions.snapshot_tag_expiry) {
		return "the expiry time of tags";
	}
	if (layout.additions.scheduled_deletion_file_size) {
		return "the size of the files scheduled for deletion";
	}
	if (layout.additions.branch_table || !layout.additions.tables_to_rebuild.empty()) {
		return "the branch key of the snapshot tables";
	}
	if (!layout.ranges.tables_to_rename.empty() || !layout.ranges.tables_to_convert.empty() ||
	    !layout.ranges.has_file_visibility || !layout.ranges.has_delete_file_visibility) {
		return "the file visibility events";
	}
	if (layout.rows.Incomplete()) {
		return "the catalog row companions";
	}
	if (layout.inlined.Incomplete()) {
		return "the inlined data visibility";
	}
	if (!layout.lineage.has_schema_versions_branch) {
		return "the branch of the schema versions";
	}
	if (!layout.lineage.has_snapshot_tag_target_branch) {
		return "the branch of the tagged snapshots";
	}
	if (!layout.lineage.has_inlined_tables_branch) {
		return "the branch of the inlined data tables";
	}
	if (!layout.id_counter.has_table) {
		return "the id counter";
	}
	if (!layout.column_id_counter.has_table) {
		return "the column id counter";
	}
	if (!layout.remap.has_table) {
		return "the record of merged snapshots";
	}
	return string();
}

bool DuckLakeMetadataManager::ProbeMetadataColumns() {
	auto &ducklake_catalog = transaction.GetCatalog();
	auto &context = *transaction.GetConnection().context;
	try {
		context.RunFunctionInTransaction([&]() {
			auto &catalog = Catalog::GetCatalog(context, ducklake_catalog.MetadataDatabaseName());
			auto schema =
			    catalog.GetSchema(context, ducklake_catalog.MetadataSchemaName(), OnEntryNotFound::RETURN_NULL);
			if (!schema) {
				// LCOV_EXCL_START
				return;
				// LCOV_EXCL_STOP
			}
			schema->Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
				if (entry.type != CatalogType::TABLE_ENTRY) {
					return;
				}
				vector<Identifier> columns;
				for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
					columns.push_back(column.Name());
				}
				probed_columns[entry.name.GetIdentifierName()] = std::move(columns);
			});
		});
	} catch (std::exception &) {
		// LCOV_EXCL_START
		probed_columns.clear();
		return false;
		// LCOV_EXCL_STOP
	}
	// a backend whose local catalog does not list the metadata schema falls back to probing table by table
	if (probed_columns.find("ducklake_metadata") == probed_columns.end()) {
		// LCOV_EXCL_START
		probed_columns.clear();
		return false;
		// LCOV_EXCL_STOP
	}
	return true;
}

bool DuckLakeMetadataManager::ProbeMetadataColumnsFromListing(string query) {
	auto result = Query(query);
	if (!result->HasError()) {
		for (auto &row : *result) {
			probed_columns[row.GetValue<string>(0)].push_back(Identifier(row.GetValue<string>(1)));
		}
		if (probed_columns.find("ducklake_metadata") != probed_columns.end()) {
			return true;
		}
	}
	// a failed listing or a schema without the metadata table falls back to probing table by table
	// LCOV_EXCL_START
	probed_columns.clear();
	return false;
	// LCOV_EXCL_STOP
}

void DuckLakeMetadataManager::ResetProbedColumns() {
	probed_columns.clear();
	probed_metadata_schema = false;
	probed_all_columns = false;
}

void DuckLakeMetadataManager::ProbeMetadataSchema() {
	// one scan of the metadata schema serves every table a pass asks about, the probes of a pass clear the memo
	if (probed_metadata_schema) {
		return;
	}
	probed_metadata_schema = true;
	probed_all_columns = ProbeMetadataColumns();
}

bool DuckLakeMetadataManager::HasMetadataColumn(const string &table, const string &column) {
	ProbeMetadataSchema();
	auto entry = probed_columns.find(table);
	if (entry == probed_columns.end()) {
		vector<Identifier> columns;
		if (!probed_all_columns) {
			// LCOV_EXCL_START
			// a catalog that lists no tables is probed table by table
			auto result = Query(StringUtil::Format("SELECT * FROM {METADATA_CATALOG}.%s LIMIT 0", table));
			if (!result->HasError()) {
				columns = result->GetNames();
			}
			// LCOV_EXCL_STOP
		}
		entry = probed_columns.emplace(table, std::move(columns)).first;
	}
	for (auto &name : entry->second) {
		if (name == column) {
			return true;
		}
	}
	return false;
}

void DuckLakeMetadataManager::MigrateInlinedColumnNames(bool probe_renamed) {
	// a dev catalog may have lost its end column already, so its latest version row names the table
	string tables_query;
	if (probe_renamed) {
		tables_query = R"(
SELECT idt.table_name AS inlined_table_name,
	(SELECT tbl.table_name FROM {METADATA_CATALOG}.ducklake_table tbl
	 WHERE tbl.table_id = idt.table_id ORDER BY tbl.begin_snapshot DESC LIMIT 1) AS user_table_name
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt)";
	} else {
		tables_query = R"(
SELECT idt.table_name AS inlined_table_name, tbl.table_name AS user_table_name
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt
LEFT JOIN {METADATA_CATALOG}.ducklake_table tbl ON idt.table_id = tbl.table_id AND tbl.end_snapshot IS NULL)";
	}
	auto tables = Query(tables_query);
	tables->ThrowIfError("Failed to list inlined-data tables while migrating to v1.1: ");
	DuckLakeInlinedColNames old_names(false);
	DuckLakeInlinedColNames new_names(true);
	vector<pair<Identifier, Identifier>> col_renames {{old_names.row_id, new_names.row_id},
	                                                  {old_names.begin_snapshot, new_names.begin_snapshot},
	                                                  {old_names.end_snapshot, new_names.end_snapshot}};
	// a query result can only be iterated once, so collect the (inlined table name, user table name) pairs
	vector<pair<Identifier, Identifier>> inlined_tables;
	string renamed_probe;
	for (auto &row : *tables) {
		auto table_name = row.GetValue<Identifier>(0);
		auto user_table_name = row.IsNull(1) ? table_name : row.GetValue<Identifier>(1);
		if (!renamed_probe.empty()) {
			renamed_probe += " UNION ALL ";
		}
		renamed_probe += StringUtil::Format("(SELECT %s, %s, %s FROM {METADATA_CATALOG}.%s LIMIT 0)", new_names.row_id,
		                                    new_names.begin_snapshot, new_names.end_snapshot, table_name);
		inlined_tables.emplace_back(std::move(table_name), std::move(user_table_name));
	}
	if (inlined_tables.empty()) {
		return;
	}
	// on a re-run one probe over all inlined tables detects an already migrated catalog
	if (probe_renamed && !Query(renamed_probe)->HasError()) {
		return;
	}
	map<Identifier, vector<pair<Identifier, Identifier>>> renames;
	for (auto &inlined_table : inlined_tables) {
		auto &table_name = inlined_table.first;
		auto &user_table_name = inlined_table.second;
		auto probe = Query(StringUtil::Format("SELECT * FROM {METADATA_CATALOG}.%s LIMIT 0", table_name));
		probe->ThrowIfError(
		    StringUtil::Format("Failed to read inlined-data table %s while migrating to v1.1: ", table_name));
		// the metadata columns are always the first three columns, user columns follow
		auto &names = probe->GetNames();
		identifier_set_t user_columns;
		for (idx_t i = col_renames.size(); i < names.size(); i++) {
			user_columns.insert(names[i]);
		}
		vector<pair<Identifier, Identifier>> table_renames;
		bool unexpected_layout = names.size() < col_renames.size();
		for (idx_t i = 0; i < col_renames.size() && !unexpected_layout; i++) {
			auto &entry = col_renames[i];
			if (names[i] == entry.second) {
				continue;
			}
			if (names[i] != entry.first) {
				unexpected_layout = true;
				break;
			}
			if (user_columns.count(entry.second)) {
				throw InvalidInputException(
				    "Failed to rename inlined-data metadata columns while migrating to v1.1: table %s has a "
				    "column %s colliding with the renamed metadata column. Rename the column and call "
				    "ducklake_flush_inlined_data() before migrating",
				    user_table_name, entry.second);
			}
			table_renames.push_back(entry);
		}
		if (unexpected_layout) {
			throw InvalidInputException(
			    "Failed to rename inlined-data metadata columns of %s while migrating to v1.1: the table has "
			    "an unexpected column layout",
			    table_name);
		}
		if (!table_renames.empty()) {
			renames.emplace(table_name, std::move(table_renames));
		}
	}
	if (!renames.empty()) {
		RenameInlinedColumns(renames);
	}
}

void DuckLakeMetadataManager::RenameInlinedColumns(
    const map<Identifier, vector<pair<Identifier, Identifier>>> &renames) {
	if (GetMetadataProfile().rename_inlined_columns_by_copy) {
		RenameInlinedColumnsByCopy(renames);
		return;
	}
	// one batch for all tables, as every metadata DDL statement can reload the catalog
	string query;
	for (auto &table : renames) {
		for (auto &column : table.second) {
			query += StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME COLUMN %s TO %s;", table.first,
			                            column.first, column.second);
		}
	}
	// with a snapshot Postgres runs the batch on the server, instead of reloading its catalog after every statement
	auto result = Execute(DuckLakeSnapshot(), query);
	result->ThrowIfError("Failed to rename inlined-data metadata columns while migrating to v1.1: ");
	ClearCache();
}

void DuckLakeMetadataManager::RenameInlinedColumnsByCopy(
    const map<Identifier, vector<pair<Identifier, Identifier>>> &renames) {
	string query;
	for (auto &table : renames) {
		auto &table_name = table.first;
		vector<string> renamed_columns;
		for (auto &column : table.second) {
			renamed_columns.push_back(StringUtil::Format("%s AS %s", column.first, column.second));
		}
		query += StringUtil::Format(
		    "CREATE TEMP TABLE ducklake_renamed_inlined AS SELECT * FROM {METADATA_CATALOG}.%s;", table_name);
		query += StringUtil::Format("DROP TABLE {METADATA_CATALOG}.%s;", table_name);
		query += StringUtil::Format(
		    "CREATE TABLE {METADATA_CATALOG}.%s AS SELECT * RENAME (%s) FROM temp.ducklake_renamed_inlined;",
		    table_name, StringUtil::Join(renamed_columns, ", "));
		query += "DROP TABLE temp.ducklake_renamed_inlined;";
	}
	auto result = Execute(query);
	result->ThrowIfError("Failed to rename inlined-data metadata columns while migrating to v1.1: ");
}

DuckLakeMetadata DuckLakeMetadataManager::LoadDuckLake() {
	auto result = Query(R"(
SELECT key, value, scope, scope_id FROM {METADATA_CATALOG}.ducklake_metadata
)");
	if (result->HasError()) {
		// preserve the original error in case the fallback also fails
		auto original_error = result->GetErrorObject().RawMessage();
		// we might be loading from a v0.1 database - if so we don't have scope yet
		result = Query(R"(
SELECT key, value FROM {METADATA_CATALOG}.ducklake_metadata
)");
		if (result->HasError()) {
			auto fallback_error = result->GetErrorObject().RawMessage();
			throw IOException("Failed to load existing DuckLake: %s\nFollowed by: %s", original_error, fallback_error);
		}
	}
	DuckLakeMetadata metadata;
	for (auto &row : *result) {
		DuckLakeTag tag;
		tag.key = row.GetValue<string>(0);
		tag.value = row.GetValue<string>(1);
		if (result->ColumnCount() == 2 || row.IsNull(2)) {
			// scope is NULL: global tag
			// global tag
			metadata.tags.push_back(std::move(tag));
			continue;
		}
		auto scope = row.GetValue<string>(2);
		if (scope == "schema") {
			// schema-level setting
			DuckLakeSchemaSetting schema_setting;
			schema_setting.schema_id = SchemaIndex(row.GetValue<idx_t>(3));
			schema_setting.tag = std::move(tag);
			metadata.schema_settings.push_back(std::move(schema_setting));
			continue;
		}
		if (scope == "table") {
			// table-level setting
			DuckLakeTableSetting table_setting;
			table_setting.table_id = TableIndex(row.GetValue<idx_t>(3));
			table_setting.tag = std::move(tag);
			metadata.table_settings.push_back(std::move(table_setting));
			continue;
		}
		throw InvalidInputException("Unsupported setting scope %s - only schema/table are supported", scope);
	}
	return metadata;
}

static DuckLakeColumnInfo &GetColumnByPath(vector<DuckLakeColumnInfo> &columns, const vector<idx_t> &path) {
	reference<DuckLakeColumnInfo> result = columns[path[0]];
	for (idx_t i = 1; i < path.size(); i++) {
		result = result.get().children[path[i]];
	}
	return result.get();
}

vector<DuckLakeTag> DuckLakeMetadataManager::LoadTags(const Value &tag_map) {
	vector<DuckLakeTag> result;
	for (auto &tag : ListValue::GetChildren(tag_map)) {
		auto &struct_children = StructValue::GetChildren(tag);
		if (struct_children[1].IsNull()) {
			continue;
		}
		DuckLakeTag tag_info;
		tag_info.key = struct_children[0].ToString();
		tag_info.value = struct_children[1].ToString();
		result.push_back(std::move(tag_info));
	}
	return result;
}

vector<DuckLakeViewColumnTag> DuckLakeMetadataManager::LoadViewColumnTags(const Value &list) {
	vector<DuckLakeViewColumnTag> result;
	if (list.IsNull()) {
		// LCOV_EXCL_START
		return result;
		// LCOV_EXCL_STOP
	}
	for (auto &val : ListValue::GetChildren(list)) {
		auto &struct_children = StructValue::GetChildren(val);
		DuckLakeViewColumnTag tag;
		tag.column_name = struct_children[0].GetValue<Identifier>();
		tag.key = struct_children[1].ToString();
		if (struct_children.size() > 2) {
			tag.value = struct_children[2].IsNull() ? Value() : struct_children[2];
		} else {
			// LCOV_EXCL_START
			tag.value = Value();
			// LCOV_EXCL_STOP
		}
		result.push_back(std::move(tag));
	}
	return result;
}

vector<DuckLakeInlinedTableInfo> DuckLakeMetadataManager::LoadInlinedDataTables(const Value &list) {
	vector<DuckLakeInlinedTableInfo> result;
	for (auto &val : ListValue::GetChildren(list)) {
		auto &struct_children = StructValue::GetChildren(val);
		DuckLakeInlinedTableInfo inlined_data_table;
		inlined_data_table.table_name = struct_children[0].GetValue<Identifier>();
		inlined_data_table.schema_version = struct_children[1].GetValue<idx_t>();
		result.push_back(std::move(inlined_data_table));
	}
	return result;
}

vector<DuckLakeMacroImplementation> DuckLakeMetadataManager::LoadMacroImplementations(const Value &list) {
	vector<DuckLakeMacroImplementation> result;
	for (auto &val : ListValue::GetChildren(list)) {
		auto &struct_children = StructValue::GetChildren(val);
		DuckLakeMacroImplementation impl_info;
		impl_info.dialect = StringValue::Get(struct_children[0]);
		impl_info.sql = StringValue::Get(struct_children[1]);
		impl_info.type = StringValue::Get(struct_children[2]);
		auto param_list = struct_children[3].GetValue<Value>();
		if (!param_list.IsNull()) {
			for (auto &param_value : ListValue::GetChildren(param_list)) {
				auto &param_struct_children = StructValue::GetChildren(param_value);
				DuckLakeMacroParameters param;
				param.parameter_name = param_struct_children[0].GetValue<Identifier>();
				param.parameter_type = StringValue::Get(param_struct_children[1]);
				param.default_value = StringValue::Get(param_struct_children[2]);
				param.default_value_type = StringValue::Get(param_struct_children[3]);
				impl_info.parameters.push_back(std::move(param));
			}
		}

		result.push_back(std::move(impl_info));
	}
	return result;
}

idx_t DuckLakeMetadataManager::GetBeginSnapshotForTable(TableIndex table_id) {
	string query = R"(
SELECT begin_snapshot
FROM {METADATA_CATALOG}.ducklake_table
WHERE table_id = {TABLE_ID})";
	auto &catalog = transaction.GetCatalog();
	if (catalog.SupportsRowVisibility()) {
		// the earliest version row of the chain is the creation of the table
		query = R"(
SELECT MIN(t.begin_snapshot)
FROM {METADATA_CATALOG}.ducklake_table t
WHERE t.table_id = {TABLE_ID} AND )" +
		        ChainConjunct(catalog.AttachedChain(), "t", "begin_snapshot");
	}
	query = StringUtil::Replace(query, "{TABLE_ID}", to_string(table_id.index));
	auto result = Query(query);
	for (auto &row : *result) {
		if (!row.IsNull(0)) {
			return row.GetValue<idx_t>(0);
		}
	}
	throw InternalException("Table %llu does not exist", table_id.index);
}

DuckLakeTableSchemaVersions DuckLakeMetadataManager::GetTableSchemaVersions(TableIndex table_id,
                                                                            DuckLakeSnapshot snapshot) {
	auto query = StringUtil::Format("SELECT MIN(schema_version), MAX(schema_version) FROM "
	                                "{METADATA_CATALOG}.ducklake_schema_versions "
	                                "WHERE table_id = %d AND begin_snapshot <= {SNAPSHOT_ID}%s",
	                                table_id.index, SchemaVersionsLineageFilter(""));
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to get the schema versions of a table from DuckLake: ");
	DuckLakeTableSchemaVersions schema_versions;
	for (auto &row : *result) {
		schema_versions.creation = OptIdx(row, 0);
		schema_versions.last_change = OptIdx(row, 1);
	}
	return schema_versions;
}

DuckLakeSnapshot DuckLakeMetadataManager::GetSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version) {
	auto &catalog = transaction.GetCatalog();
	DuckLakeSnapshot cached;
	if (catalog.TryGetSchemaVersionRowSnapshot(table_id, schema_version, cached)) {
		return cached;
	}
	// a schema version can name a table that did not change at it: an inlined data table or a data file is created
	// at the version of its commit. The table is then as of its latest version row below that version
	auto query = StringUtil::Format(R"(
SELECT begin_snapshot, schema_version
FROM {METADATA_CATALOG}.ducklake_schema_versions
WHERE table_id = %d AND schema_version <= %d%s
ORDER BY schema_version DESC
LIMIT 1)",
	                                table_id.index, schema_version, SchemaVersionsLineageFilter(""));
	auto result = Query(query);
	result->ThrowIfError("Failed to get the version row of a schema version from DuckLake: ");
	for (auto &row : *result) {
		DuckLakeSnapshot snapshot(row.GetValue<idx_t>(0), row.GetValue<idx_t>(1), 0, 0);
		// only cache rows that are already committed - a schema version written by this transaction can still
		// be rolled back
		if (!transaction.ChangesMade()) {
			catalog.CacheSchemaVersionRowSnapshot(table_id, schema_version, snapshot);
		}
		return snapshot;
	}
	return GetTableCreationSnapshot(table_id, schema_version);
}

DuckLakeSnapshot DuckLakeMetadataManager::GetTableCreationSnapshot(TableIndex table_id, idx_t schema_version) {
	// without a version row the table is read as created, under the schema version of its creation: the schema
	// is cached per version, and a snapshot with another version would cache this one under that version
	auto begin_snapshot = GetBeginSnapshotForTable(table_id);
	auto result = Query(StringUtil::Format(
	    "SELECT schema_version FROM {METADATA_CATALOG}.ducklake_snapshot WHERE snapshot_id = %d", begin_snapshot));
	result->ThrowIfError("Failed to get the schema version of the creation of a table from DuckLake: ");
	for (auto &row : *result) {
		return DuckLakeSnapshot(begin_snapshot, row.GetValue<idx_t>(0), 0, 0);
	}
	// the creation snapshot was expired (a catalog without version rows, migrated from before they existed): its
	// version is unknown, so the table is read as created under the version that was asked for
	return DuckLakeSnapshot(begin_snapshot, schema_version, 0, 0);
}

string DuckLakeMetadataManager::VersionSnapshotSql(const DuckLakeBranchChain &chain, TableIndex table_id,
                                                   idx_t schema_version,
                                                   optional_ptr<const DuckLakeSnapshot> snapshot) {
	auto lineage_filter = " AND " + VersionRowsInLineage(chain, "");
	// a snapshot has the table of the version when it reads the table and no change of it lies between the two
	auto has_version = [&](idx_t snapshot_id, const string &changes) {
		auto alive = RowVisibility(chain, "tbl", RowKind("table"), to_string(snapshot_id));
		return StringUtil::Format(R"((
		SELECT MAX(CASE WHEN %s THEN schema_version END) =
			MAX(CASE WHEN schema_version <= %d THEN schema_version END)
		FROM {METADATA_CATALOG}.ducklake_schema_versions
		WHERE table_id = %d%s
	) AND EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_table tbl WHERE tbl.table_id = %d AND %s))",
		                          changes, schema_version, table_id.index, lineage_filter, table_id.index, alive);
	};
	string at_snapshot;
	if (snapshot) {
		auto condition = has_version(snapshot->snapshot_id, "schema_version <= " + to_string(snapshot->schema_version));
		// an expiry can delete the row of this snapshot beside the transaction
		at_snapshot = StringUtil::Format(R"(
	SELECT %d AS snapshot_id, %d AS schema_version, 0 AS precedence
	WHERE %s
	UNION ALL)",
		                                 snapshot->snapshot_id, snapshot->schema_version, condition);
	}
	// a branch without a parent has no fork, snapshot 0 of main holds no table
	auto fork_cap = chain.SegmentCap(0);
	auto fork = fork_cap.IsValid() ? fork_cap.GetIndex() : 0;
	return StringUtil::Format(R"(
SELECT snapshot_id, schema_version
FROM (%s
	SELECT snapshot_id, schema_version, 1 AS precedence
	FROM {METADATA_CATALOG}.ducklake_snapshot
	WHERE branch_id = 0 AND snapshot_id = %d AND %s
	UNION ALL
	SELECT begin_snapshot, schema_version, 2
	FROM {METADATA_CATALOG}.ducklake_schema_versions
	WHERE table_id = %d AND schema_version <= %d%s
) versions
ORDER BY precedence ASC, schema_version DESC
LIMIT 1)",
	                          at_snapshot, fork, has_version(fork, "branch_id = 0"), table_id.index, schema_version,
	                          lineage_filter);
}

DuckLakeSnapshot DuckLakeMetadataManager::GetSnapshotForSchemaVersion(TableIndex table_id, idx_t schema_version,
                                                                      idx_t registrar) {
	auto &catalog = transaction.GetCatalog();
	if (!catalog.OnBranch()) {
		return GetSchemaVersionRowSnapshot(table_id, schema_version);
	}
	DuckLakeSnapshot current;
	optional_ptr<const DuckLakeSnapshot> snapshot;
	if (registrar != 0 || catalog.CatalogSnapshot()) {
		// a branch without a parent has no fork, and a pin can stand below a change that the fork holds
		current = transaction.GetSnapshot();
		snapshot = current;
	}
	auto result = Query(VersionSnapshotSql(catalog.AttachedChain(), table_id, schema_version, snapshot));
	result->ThrowIfError("Failed to get the version row of a schema version from DuckLake: ");
	for (auto &row : *result) {
		return DuckLakeSnapshot(row.GetValue<idx_t>(0), row.GetValue<idx_t>(1), 0, 0);
	}
	return GetTableCreationSnapshot(table_id, schema_version);
}

string DuckLakeMetadataManager::GetNetDataFileRowCountSql(TableIndex table_id, const Identifier &inlined_deletion_table,
                                                          bool file_events, const DuckLakeBranchChain &chain,
                                                          bool require_exact, bool exclude_new_files) {
	auto data_files = DataFileSource(file_events, chain, "{METADATA_CATALOG}", table_id.index);
	auto delete_files = DeleteFileSource(file_events, chain, "{METADATA_CATALOG}", table_id.index);
	// Compute sum(record_count) - sum(delete_count) - inlined_deletions in a single query.
	// Delete files are only counted if their corresponding data file is still visible.
	// (When a data file's end_snapshot is set — e.g. TRUNCATE — associated deletes don't count.)
	auto count_aggregate = [&](const string &count_column, const string &partial_max_column) {
		auto count = StringUtil::Format("COALESCE(SUM(%s), 0)", count_column);
		if (require_exact) {
			// Partially visible files cannot supply an exact count for this snapshot.
			return StringUtil::Format("CASE WHEN MAX(%s) > {SNAPSHOT_ID} THEN NULL ELSE %s END", partial_max_column,
			                          count);
		}
		return count;
	};
	string inlined_deletion_subquery = "0";
	if (!inlined_deletion_table.empty()) {
		inlined_deletion_subquery = StringUtil::Format(R"(
COALESCE((SELECT COUNT(*) FROM {METADATA_CATALOG}.%s del
          JOIN %s data ON del.file_id = data.data_file_id
          WHERE %s
            AND data.table_id = {TABLE_ID}
            AND {SNAPSHOT_ID} >= data.begin_snapshot
            AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL)), 0))",
		                                               inlined_deletion_table, data_files,
		                                               InlinedDeletionView(file_events, chain, "del", "{SNAPSHOT_ID}"));
	}
	string query = StringUtil::Format(R"(
SELECT
  (SELECT %s FROM %s
            WHERE table_id = {TABLE_ID}%s
              AND {SNAPSHOT_ID} >= begin_snapshot
              AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL))
  -
  (SELECT %s FROM %s del
            JOIN %s data ON del.data_file_id = data.data_file_id
            WHERE del.table_id = {TABLE_ID}
              AND {SNAPSHOT_ID} >= del.begin_snapshot
              AND ({SNAPSHOT_ID} < del.end_snapshot OR del.end_snapshot IS NULL)
              AND {SNAPSHOT_ID} >= data.begin_snapshot
              AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL))
  -
  %s)",
	                                  count_aggregate("record_count", "partial_max"), data_files,
	                                  exclude_new_files ? "\n              AND data_file_id < {NEXT_FILE_ID}" : "",
	                                  count_aggregate("del.delete_count", "del.partial_max"), delete_files, data_files,
	                                  inlined_deletion_subquery);
	return StringUtil::Replace(query, "{TABLE_ID}", to_string(table_id.index));
}

idx_t DuckLakeMetadataManager::GetNetDataFileRowCount(TableIndex table_id, DuckLakeSnapshot snapshot) {
	auto query =
	    GetNetDataFileRowCountSql(table_id, GetInlinedDeletionTableName(table_id, snapshot),
	                              WritesFileVisibilityEvents(), transaction.GetCatalog().AttachedChain(), false, true);
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to get data file row count from DuckLake: ");
	for (auto &row : *result) {
		return row.GetValue<idx_t>(0);
	}
	// LCOV_EXCL_START
	return 0;
	// LCOV_EXCL_STOP
}

optional_idx DuckLakeMetadataManager::GetNetDataFileRowCountForStats(TableIndex table_id, DuckLakeSnapshot snapshot) {
	auto query =
	    GetNetDataFileRowCountSql(table_id, GetInlinedDeletionTableName(table_id, snapshot),
	                              WritesFileVisibilityEvents(), transaction.GetCatalog().AttachedChain(), true);
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to get exact data file row count from DuckLake: ");
	for (auto &row : *result) {
		return OptIdx(row, 0);
	}
	// LCOV_EXCL_START
	return optional_idx();
	// LCOV_EXCL_STOP
}

string DuckLakeMetadataManager::GetInlinedRowCountsSql(const Identifier &inlined_table_name,
                                                       const DuckLakeInlinedColNames &col_names, bool row_visibility) {
	return StringUtil::Format(R"(
SELECT COUNT(*), COUNT(CASE WHEN {SNAPSHOT_ID} < %s OR %s IS NULL THEN 1 END)
FROM %s inlined_data
WHERE {SNAPSHOT_ID} >= %s)",
	                          col_names.end_snapshot, col_names.end_snapshot,
	                          InlinedRowSource(inlined_table_name, col_names, row_visibility),
	                          col_names.begin_snapshot);
}

optional_idx DuckLakeMetadataManager::GetNetRowCount(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot) {
	// CanUseGlobalStats keeps the net count on main, both halves render the chain of the attach all the same
	auto file_count = GetNetDataFileRowCountForStats(table.GetTableId(), snapshot);
	if (!file_count.IsValid()) {
		return optional_idx();
	}
	return file_count.GetIndex() + table.GetNetInlinedRowCount(transaction, snapshot);
}

idx_t DuckLakeMetadataManager::GetNetInlinedRowCount(const Identifier &inlined_table_name, DuckLakeSnapshot snapshot) {
	auto &catalog = transaction.GetCatalog();
	auto &chain = catalog.AttachedChain();
	auto col_names = InlinedColNames();
	string query;
	if (chain.OnBranch()) {
		// the versions born in the view of the chain that no end of the view closes
		query = StringUtil::Format(
		    R"(
SELECT COUNT(*)
FROM {METADATA_CATALOG}.%s inlined_data
WHERE %s;
)",
		    inlined_table_name,
		    RowVisibility(chain, "inlined_data", InlinedRowKind(inlined_table_name, col_names), "{SNAPSHOT_ID}"));
	} else {
		query =
		    ReadInlinedDataAggregatesSql(inlined_table_name, "COUNT(*)", col_names, catalog.SupportsRowVisibility());
	}
	auto result = Query(snapshot, query);
	CheckInlinedDataReadError(*result, inlined_table_name);
	for (auto &row : *result) {
		return row.GetValue<idx_t>(0);
	}
	// LCOV_EXCL_START
	return 0;
	// LCOV_EXCL_STOP
}

//! The live version rows of an alias at the read snapshot, by their range in 1.x or in the chain view from 2.0 on
static string LiveRowFilter(bool row_visibility, const DuckLakeBranchChain &chain, const string &alias,
                            const string &kind, const string &read_snapshot = "{SNAPSHOT_ID}") {
	if (row_visibility) {
		return DuckLakeMetadataManager::RowVisibility(chain, alias, DuckLakeMetadataManager::RowKind(kind),
		                                              read_snapshot);
	}
	return StringUtil::Format("%s >= %s.begin_snapshot AND (%s < %s.end_snapshot OR %s.end_snapshot IS NULL)",
	                          read_snapshot, alias, read_snapshot, alias, alias);
}

string DuckLakeMetadataManager::GetTableColumnSchemaSql(TableIndex table_id, bool row_visibility,
                                                        const DuckLakeBranchChain &chain, bool initial_defaults) {
	// Return the full flattened schema: top-level roots (parent_column IS NULL) and every nested leaf, each with its
	// own column_id (== FieldIndex) and its own leaf column_type. Callers distinguish roots from leaves via
	// parent_column. column_order == column_id for every row, so the ordering stays deterministic.
	return StringUtil::Format(R"(
SELECT column_id, column_name, column_type, parent_column%s
FROM {METADATA_CATALOG}.ducklake_column col
WHERE table_id = %d
  AND %s
ORDER BY column_order ASC)",
	                          initial_defaults ? ", initial_default" : "", table_id.index,
	                          LiveRowFilter(row_visibility, chain, "col", "column"));
}

string DuckLakeMetadataManager::GetInlinedTableNamesSql(TableIndex table_id, bool row_visibility,
                                                        const DuckLakeBranchChain &chain) {
	// a branch reads the tables of its chain, each with its schema version and the branch that registered it
	string columns = chain.OnBranch() ? ", schema_version, branch_id" : "";
	string order = chain.OnBranch() ? "\nORDER BY schema_version ASC, branch_id ASC" : "";
	return StringUtil::Format(R"(
SELECT DISTINCT table_name%s
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables
WHERE table_id = %d%s%s)",
	                          columns, table_id.index, BirthChainFilter(row_visibility, chain, ""), order);
}

string DuckLakeMetadataManager::GetInlinedTablesBeforeSchemaChangeSql(TableIndex table_id, bool row_visibility,
                                                                      const DuckLakeBranchChain &chain) {
	// the registrations and the schema versions the chain reads
	auto lineage_filter = BirthChainFilter(row_visibility, chain, "");
	return StringUtil::Format(R"(
SELECT table_name
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables
WHERE table_id = %d%s AND schema_version < (
	SELECT MAX(schema_version)
	FROM {METADATA_CATALOG}.ducklake_schema_versions
	WHERE table_id = %d AND begin_snapshot <= {SNAPSHOT_ID}%s
))",
	                          table_id.index, lineage_filter, table_id.index, lineage_filter);
}

string DuckLakeMetadataManager::GetInlinedTableColumnsSql(optional_idx table_id, bool row_visibility,
                                                          const DuckLakeBranchChain &chain, bool lineage_columns) {
	string table_filter;
	string column_filter;
	if (table_id.IsValid()) {
		table_filter = StringUtil::Format("\n\tWHERE idt.table_id = %d", table_id.GetIndex());
		column_filter = StringUtil::Format(" AND col.table_id = %d", table_id.GetIndex());
	}
	if (row_visibility && lineage_columns) {
		table_filter += (table_id.IsValid() ? " AND " : "\n\tWHERE ") + ChainConjunct(chain, "idt", "begin_snapshot");
	}
	string earlier_version;
	if (!row_visibility) {
		// before 2.0 an inlined table without a version row of its own has the columns of the last one before it
		earlier_version = R"((
		SELECT MAX(v.begin_snapshot) FROM {METADATA_CATALOG}.ducklake_schema_versions v
		WHERE v.table_id = idt.table_id AND v.schema_version < idt.schema_version
	), )";
	}
	// each inlined table supplies the read snapshot of its columns, the begin of its schema version
	return StringUtil::Format(
	    R"(
WITH inlined AS (
	SELECT idt.table_id, idt.table_name, COALESCE(sv.begin_snapshot, %s(
		SELECT MIN(t.begin_snapshot) FROM {METADATA_CATALOG}.ducklake_table t WHERE t.table_id = idt.table_id%s
	)) AS snapshot_id
	FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt
	LEFT JOIN {METADATA_CATALOG}.ducklake_schema_versions sv
		ON sv.table_id = idt.table_id AND sv.schema_version = idt.schema_version%s%s
)
SELECT inlined.table_name, col.column_name, col.column_type, col.column_id
FROM inlined
JOIN {METADATA_CATALOG}.ducklake_column col ON col.table_id = inlined.table_id AND col.parent_column IS NULL%s
WHERE %s
)",
	    earlier_version, BirthChainFilter(row_visibility, chain, "t"),
	    BirthChainFilter(row_visibility && lineage_columns, chain, "sv"), table_filter, column_filter,
	    LiveRowFilter(row_visibility, chain, "col", "column", "inlined.snapshot_id"));
}

string DuckLakeMetadataManager::GetInlinedTableColumnChangesSql(TableIndex table_id) {
	// the constant table id plans faster than a correlated subquery
	return StringUtil::Format(R"(
WITH inlined AS (
	SELECT idt.table_id, idt.table_name, COALESCE(MAX(sv.begin_snapshot), (
		SELECT MIN(begin_snapshot) FROM {METADATA_CATALOG}.ducklake_table WHERE table_id = %d
	)) AS snapshot_id
	FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt
	LEFT JOIN {METADATA_CATALOG}.ducklake_schema_versions sv
		ON sv.table_id = %d AND sv.schema_version <= idt.schema_version
	WHERE idt.table_id = %d
	GROUP BY idt.table_id, idt.table_name
)
SELECT inlined.table_name, col.column_name, col.column_type, col.column_id, col.begin_snapshot <= inlined.snapshot_id,
	CASE WHEN col.begin_snapshot > inlined.snapshot_id THEN col.begin_snapshot ELSE col.end_snapshot END
FROM inlined
JOIN {METADATA_CATALOG}.ducklake_column col ON col.table_id = inlined.table_id AND col.parent_column IS NULL AND col.table_id = %d
WHERE col.end_snapshot IS NULL OR col.end_snapshot > inlined.snapshot_id
)",
	                          table_id.index, table_id.index, table_id.index, table_id.index);
}

void DuckLakeMetadataManager::VerifyInlinedTableName(const Identifier &inlined_table_name, TableIndex table_id,
                                                     idx_t registrar, optional_idx schema_version) {
	idx_t named_version;
	optional_idx named_branch;
	auto named_id = ParseInlinedTableName(inlined_table_name.GetIdentifierName(), named_version, named_branch);
	if (registrar != 0) {
		// the name of a table of a branch carries the table, the schema version and the branch of its registration
		if (!named_id.IsValid() || named_id.GetIndex() != table_id.index ||
		    named_version != schema_version.GetIndex() || named_branch != optional_idx(registrar)) {
			throw InvalidInputException("Corrupt DuckLake - inlined data table %s is registered by branch %d for "
			                            "table %d and schema version %d, which its name does not carry",
			                            inlined_table_name.GetIdentifierName(), registrar, table_id.index,
			                            schema_version.GetIndex());
		}
		return;
	}
	if (!named_id.IsValid()) {
		return;
	}
	if (named_branch.IsValid()) {
		// a name with a branch part is no name of a table of main
		ThrowUnreadableInlinedTableName(inlined_table_name);
	}
	// the readers take the table of a version from the name of its payload
	if (named_id.GetIndex() != table_id.index) {
		throw InvalidInputException("Corrupt DuckLake - inlined data table %s is registered for table %d, this build "
		                            "names the inlined data tables ducklake_inlined_data_<table>_<version>",
		                            inlined_table_name.GetIdentifierName(), table_id.index);
	}
}

vector<DuckLakeInlinedTableInfo> DuckLakeMetadataManager::GetInlinedDataTables(const DuckLakeTableEntry &table,
                                                                               DuckLakeSnapshot snapshot) {
	if (transaction.GetCatalog().OnBranch()) {
		// a restored catalog can hold another list of tables under the schema version of the cached one
		return GetRegisteredInlinedTables(table.GetTableId());
	}
	auto &inlined_data_tables = table.GetInlinedDataTables();
	if (transaction.GetCatalog().SupportsRowVisibility()) {
		for (auto &inlined_table : inlined_data_tables) {
			VerifyInlinedTableName(inlined_table.table_name, table.GetTableId(), inlined_table.branch_id,
			                       inlined_table.schema_version);
		}
	}
	// another attach can drop superseded inlined tables without bumping the schema version
	bool may_be_dropped = inlined_data_tables.size() > 1;
	if (inlined_data_tables.size() == 1) {
		// the only inlined table can be superseded after an older or pinned snapshot
		may_be_dropped = transaction.GetCatalog().CatalogSnapshot() ||
		                 snapshot.schema_version < transaction.GetSnapshot().schema_version;
	}
	if (!may_be_dropped) {
		return inlined_data_tables;
	}
	auto registered_tables = GetInlinedTableNames(table.GetTableId());
	vector<DuckLakeInlinedTableInfo> result;
	for (auto &inlined_table : inlined_data_tables) {
		if (registered_tables.find(inlined_table.table_name) != registered_tables.end()) {
			result.push_back(inlined_table);
		}
	}
	return result;
}

vector<DuckLakeInlinedTableInfo>
DuckLakeMetadataManager::SplitInlinedTables(TableIndex table_id,
                                            const vector<DuckLakeInlinedTableInfo> &inlined_tables) {
	auto &catalog = transaction.GetCatalog();
	if (inlined_tables.empty() || IsRemote() || catalog.SupportsRowVisibility()) {
		return inlined_tables;
	}
	auto last_change = catalog.GetTableSchemaVersions(transaction, table_id).last_change;
	idx_t newest_version = 0;
	for (auto &inlined_table : inlined_tables) {
		newest_version = MaxValue(newest_version, inlined_table.schema_version);
	}
	// the scans of a statement can split their inlined tables in parallel, the lock makes them share one lookup
	lock_guard<mutex> guard(split_inlined_tables_memo_lock);
	map<idx_t, idx_t> column_changes;
	vector<DuckLakeInlinedTableInfo> result;
	for (auto &inlined_table : inlined_tables) {
		if (DuckLakeTableEntry::IsCurrentInlinedDataTable(inlined_table.schema_version, last_change)) {
			result.push_back(inlined_table);
			continue;
		}
		auto memo = split_inlined_tables_memo.find(inlined_table.table_name);
		if (memo != split_inlined_tables_memo.end()) {
			result.insert(result.end(), memo->second.begin(), memo->second.end());
			continue;
		}
		vector<DuckLakeInlinedTableInfo> parts;
		if (!catalog.TryGetSplitInlinedTable(transaction, inlined_table.table_name, parts)) {
			if (column_changes.empty() &&
			    !catalog.TryGetColumnChanges(table_id, last_change.GetIndex(), column_changes)) {
				column_changes = GetColumnChanges(table_id, inlined_tables);
			}
			parts = SplitInlinedTable(table_id, inlined_table, column_changes);
			// on Quack a transaction sees changes after its snapshot, but not the columns that they give a table
			auto newest_snapshot = transaction.GetNewestVisibleSnapshotId();
			bool has_newer_change = column_changes.upper_bound(newest_snapshot) != column_changes.end();
			if (!transaction.ChangesMade() && !has_newer_change) {
				catalog.CacheColumnChanges(table_id, last_change.GetIndex(), column_changes);
				// DuckDB 1.5 only writes rows into the newest inlined data table of a table
				bool superseded = inlined_table.schema_version < newest_version;
				catalog.CacheSplitInlinedTable(transaction, inlined_table.table_name, parts, superseded);
			}
		}
		result.insert(result.end(), parts.begin(), parts.end());
		split_inlined_tables_memo.emplace(inlined_table.table_name, std::move(parts));
	}
	return result;
}

map<idx_t, idx_t> DuckLakeMetadataManager::GetColumnChanges(TableIndex table_id,
                                                            const vector<DuckLakeInlinedTableInfo> &inlined_tables) {
	auto result = Query(StringUtil::Format(R"(
SELECT column_id, begin_snapshot, end_snapshot
FROM {METADATA_CATALOG}.ducklake_column
WHERE table_id = %d
UNION ALL
SELECT NULL, begin_snapshot, schema_version
FROM {METADATA_CATALOG}.ducklake_schema_versions
WHERE table_id = %d)",
	                                       table_id.index, table_id.index));
	result->ThrowIfError("Failed to get the column changes of a table from DuckLake: ");
	map<idx_t, idx_t> column_changes;
	map<idx_t, idx_t> column_begins;
	set<pair<idx_t, idx_t>> version_rows;
	for (auto &row : *result) {
		auto begin_snapshot = row.GetValue<idx_t>(1);
		if (row.IsNull(0)) {
			// a version row has no column
			version_rows.emplace(row.GetValue<idx_t>(2), begin_snapshot);
			continue;
		}
		// the later begins of a column are left out, DuckDB 1.3 can have kept its older row until the next change
		auto column_begin = column_begins.emplace(row.GetValue<idx_t>(0), begin_snapshot).first;
		column_begin->second = MinValue(column_begin->second, begin_snapshot);
		if (!row.IsNull(2)) {
			column_changes[row.GetValue<idx_t>(2)] = 0;
		}
	}
	for (auto &column_begin : column_begins) {
		column_changes[column_begin.second] = 0;
	}
	for (auto &version_row : version_rows) {
		auto change = column_changes.find(version_row.second);
		if (change != column_changes.end() && change->second == 0) {
			change->second = version_row.first;
		}
	}
	if (transaction.ChangesMade()) {
		return column_changes;
	}
	for (auto &inlined_table : inlined_tables) {
		auto version_row = version_rows.lower_bound(make_pair(inlined_table.schema_version + 1, idx_t(0)));
		if (version_row != version_rows.begin()) {
			--version_row;
			DuckLakeSnapshot snapshot(version_row->second, version_row->first, 0, 0);
			transaction.GetCatalog().CacheSchemaVersionRowSnapshot(table_id, inlined_table.schema_version, snapshot);
		}
	}
	return column_changes;
}

//! The schema version whose columns the rows of an inlined data table have from a snapshot on
struct InlinedRowsVersion {
	idx_t schema_version;
	idx_t first_snapshot;
};

vector<DuckLakeInlinedTableInfo>
DuckLakeMetadataManager::SplitInlinedTable(TableIndex table_id, const DuckLakeInlinedTableInfo &inlined_table,
                                           const map<idx_t, idx_t> &column_changes) {
	// DuckDB 1.5.1 can have moved the last version row of a table to its creation, which is not a later change
	auto registered_snapshot = GetSchemaVersionRowSnapshot(table_id, inlined_table.schema_version).snapshot_id;
	if (column_changes.upper_bound(registered_snapshot) == column_changes.end()) {
		// without a later change all rows have the registered columns
		return {inlined_table};
	}
	auto &table_name = inlined_table.table_name;
	auto begin_snapshot = SQLIdentifier::ToString(InlinedColNames().begin_snapshot);
	auto result = Query(StringUtil::Format("SELECT DISTINCT %s FROM {METADATA_CATALOG}.%s ORDER BY ALL ASC",
	                                       begin_snapshot, table_name));
	CheckInlinedDataReadError(*result, table_name);
	vector<InlinedRowsVersion> versions;
	for (auto &row : *result) {
		auto row_snapshot = row.GetValue<idx_t>(0);
		auto schema_version = inlined_table.schema_version;
		auto change = column_changes.upper_bound(row_snapshot);
		if (change != column_changes.begin() && std::prev(change)->first > registered_snapshot) {
			// the rows after a change without a version row keep the registered columns
			schema_version = MaxValue(schema_version, std::prev(change)->second);
		}
		if (versions.empty() || versions.back().schema_version != schema_version) {
			versions.push_back({schema_version, row_snapshot});
		}
	}
	if (versions.empty()) {
		// an inlined data table without rows is not read, it can have the column names of any change
		return {};
	}
	if (versions.size() == 1 && versions[0].schema_version == inlined_table.schema_version) {
		return {inlined_table};
	}
	auto stored_columns = Query(StringUtil::Format("SELECT * FROM {METADATA_CATALOG}.%s LIMIT 0", table_name));
	CheckInlinedDataReadError(*stored_columns, table_name);
	auto &catalog = transaction.GetCatalog();
	vector<DuckLakeInlinedTableInfo> parts;
	for (idx_t i = 0; i < versions.size(); i++) {
		vector<string> conditions;
		if (i > 0) {
			conditions.push_back(StringUtil::Format("%s >= %d", begin_snapshot, versions[i].first_snapshot));
		}
		if (i + 1 < versions.size()) {
			conditions.push_back(StringUtil::Format("%s < %d", begin_snapshot, versions[i + 1].first_snapshot));
		}
		auto filter = conditions.empty() ? string() : " WHERE " + StringUtil::Join(conditions, " AND ");
		auto part = inlined_table;
		part.schema_version = versions[i].schema_version;
		if (part.schema_version == inlined_table.schema_version) {
			part.row_source = StringUtil::Format("(SELECT * FROM {METADATA_CATALOG}.%s%s)", table_name, filter);
		} else {
			auto table = catalog.GetTableAtSchemaVersion(transaction, table_id, part.schema_version);
			if (!table) {
				// LCOV_EXCL_START
				throw InvalidInputException("Failed to read inlined data from DuckLake table %s: table %llu does not "
				                            "exist at schema version %llu",
				                            table_name, table_id.index, part.schema_version);
				// LCOV_EXCL_STOP
			}
			part.row_source = InlinedRowsByPosition(table_name, *stored_columns, *table, filter);
		}
		parts.push_back(std::move(part));
	}
	return parts;
}

string DuckLakeMetadataManager::InlinedRowsByPosition(const Identifier &inlined_table_name,
                                                      const QueryResult &stored_columns,
                                                      const DuckLakeTableEntry &table, const string &filter) {
	auto col_names = InlinedColNames();
	vector<string> columns {SQLIdentifier::ToString(col_names.row_id),
	                        SQLIdentifier::ToString(col_names.begin_snapshot),
	                        SQLIdentifier::ToString(col_names.end_snapshot)};
	for (auto &col : table.GetColumns().Physical()) {
		// Postgres fills the stored columns after a shorter row with NULL, a column that is not stored is NULL as well
		auto position = columns.size();
		string column = "NULL";
		if (position < stored_columns.ColumnCount()) {
			column = StoredValueAs(SQLIdentifier::ToString(stored_columns.GetNames()[position]),
			                       stored_columns.GetTypes()[position], col.Type());
		}
		auto name = SQLIdentifier::ToString(col.Name());
		if (CastColumnToTarget(name, col.Type()) == name) {
			// the readers do not cast it, but the stored column can have the type of an older change
			column = StringUtil::Format("CAST(%s AS %s)", column, col.Type().ToString());
		}
		columns.push_back(column + " AS " + name);
	}
	return StringUtil::Format("(SELECT %s FROM {METADATA_CATALOG}.%s%s)", StringUtil::Join(columns, ", "),
	                          inlined_table_name, filter);
}

string DuckLakeMetadataManager::StoredValueAs(const string &value, const LogicalType &stored_type,
                                              const LogicalType &type, idx_t depth) {
	if (DuckLakeTypes::IsNested(stored_type) && DuckLakeTypes::IsNested(type)) {
		return StoredNestedValueAs(value, stored_type, type, depth);
	}
	auto storage_type = DuckLakeUtil::GetInlinedStorageType(*this, type);
	bool is_native = TypeIsNativelySupported(storage_type);
	// Postgres stores strings as BYTEA
	bool read_as_blob =
	    storage_type.id() == LogicalTypeId::BLOB || (storage_type.id() == LogicalTypeId::VARCHAR && !is_native);
	if (read_as_blob && !is_native && stored_type.id() == LogicalTypeId::VARCHAR) {
		// a text column took the bytes as a hex literal, DuckLake 0.3 stored strings as they are
		return StringUtil::Format("CASE WHEN regexp_full_match(%s, '\\\\x([0-9a-f]{2})*') "
		                          "THEN unhex(substring(%s, 3)) ELSE encode(%s) END",
		                          value, value, value);
	}
	if (read_as_blob) {
		return "CAST(" + value + " AS BLOB)";
	}
	if (stored_type.id() == LogicalTypeId::BLOB && storage_type.id() != LogicalTypeId::UUID) {
		// a BLOB column took the text of the value, only a UUID is stored as its bytes
		return "decode(" + value + ")";
	}
	return value;
}

string DuckLakeMetadataManager::StoredNestedValueAs(const string &value, const LogicalType &stored_type,
                                                    const LogicalType &type, idx_t depth) {
	if (stored_type == type) {
		return value;
	}
	if (stored_type.id() != type.id()) {
		// text carries a NULL between any two nested types
		return "CAST(" + value + " AS VARCHAR)";
	}
	string result;
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		auto element = "__ducklake_element_" + to_string(depth);
		auto element_value =
		    StoredValueAs(element, ListType::GetChildType(stored_type), ListType::GetChildType(type), depth + 1);
		return StringUtil::Format("list_transform(%s, lambda %s: %s)", value, element, element_value);
	}
	case LogicalTypeId::MAP: {
		auto keys = StoredValueAs("map_keys(" + value + ")", LogicalType::LIST(MapType::KeyType(stored_type)),
		                          LogicalType::LIST(MapType::KeyType(type)), depth);
		auto values = StoredValueAs("map_values(" + value + ")", LogicalType::LIST(MapType::ValueType(stored_type)),
		                            LogicalType::LIST(MapType::ValueType(type)), depth);
		result = StringUtil::Format("map(%s, %s)", keys, values);
		break;
	}
	default: {
		// a cast would refuse two structs without a common field, even for NULL
		vector<string> fields;
		for (auto &child : StructType::GetChildTypes(type)) {
			auto name = SQLString::ToString(child.first.GetIdentifierName());
			string field = "NULL";
			for (auto &stored_child : StructType::GetChildTypes(stored_type)) {
				if (stored_child.first == child.first) {
					auto stored_field = StringUtil::Format("struct_extract(%s, %s)", value, name);
					field = StoredValueAs(stored_field, stored_child.second, child.second, depth);
				}
			}
			fields.push_back(name + ": " + field);
		}
		result = "{" + StringUtil::Join(fields, ", ") + "}";
		break;
	}
	}
	return StringUtil::Format("CASE WHEN %s IS NULL THEN NULL ELSE %s END", value, result);
}

vector<DuckLakeInlinedTableInfo> DuckLakeMetadataManager::GetRegisteredInlinedTables(TableIndex table_id) {
	auto &catalog = transaction.GetCatalog();
	auto result = Query(GetInlinedTableNamesSql(table_id, catalog.SupportsRowVisibility(), catalog.AttachedChain()));
	result->ThrowIfError("Failed to get inlined data tables from DuckLake: ");
	vector<DuckLakeInlinedTableInfo> inlined_tables;
	for (auto &row : *result) {
		DuckLakeInlinedTableInfo inlined_table;
		inlined_table.table_name = row.GetValue<Identifier>(0);
		inlined_table.schema_version = row.GetValue<idx_t>(1);
		inlined_table.branch_id = row.GetValue<idx_t>(2);
		VerifyInlinedTableName(inlined_table.table_name, table_id, inlined_table.branch_id,
		                       inlined_table.schema_version);
		inlined_tables.push_back(std::move(inlined_table));
	}
	return inlined_tables;
}

identifier_set_t DuckLakeMetadataManager::GetInlinedTableNames(TableIndex table_id) {
	auto &catalog = transaction.GetCatalog();
	auto result = Query(GetInlinedTableNamesSql(table_id, catalog.SupportsRowVisibility(), catalog.AttachedChain()));
	result->ThrowIfError("Failed to get inlined data tables from DuckLake: ");
	identifier_set_t table_names;
	for (auto &row : *result) {
		table_names.insert(row.GetValue<Identifier>(0));
	}
	return table_names;
}

DuckLakeCatalogInfo DuckLakeMetadataManager::GetCatalogForSnapshot(DuckLakeSnapshot snapshot) {
	auto &ducklake_catalog = transaction.GetCatalog();
	return BuildCatalogForSnapshot(
	    snapshot, [this](DuckLakeSnapshot s, string q) { return Query(s, q); }, ducklake_catalog.DataPath(),
	    ducklake_catalog.Separator(), ducklake_catalog.SupportsV1_1Metadata(), ducklake_catalog.SupportsRowVisibility(),
	    ducklake_catalog.AttachedChain());
}

DuckLakeCatalogInfo DuckLakeMetadataManager::BuildCatalogForSnapshot(
    DuckLakeSnapshot snapshot, const std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string)> &query_executor,
    const string &base_data_path, const string &separator, bool supports_v1_1_metadata, bool row_visibility,
    const DuckLakeBranchChain &chain) {
	DuckLakeCatalogInfo catalog;
	// load the schema information
	string parent_schema_select = supports_v1_1_metadata ? ", parent_schema_id" : "";
	auto result = query_executor(snapshot, StringUtil::Format(R"(
SELECT schema_id, schema_uuid::VARCHAR, schema_name, path, path_is_relative%s
FROM {METADATA_CATALOG}.ducklake_schema sch
WHERE %s
)",
	                                                          parent_schema_select,
	                                                          LiveRowFilter(row_visibility, chain, "sch", "schema")));
	result->ThrowIfError("Failed to get schema information from DuckLake: ");
	map<SchemaIndex, idx_t> schema_map;
	for (auto &row : *result) {
		DuckLakeSchemaInfo schema;
		schema.id = SchemaIndex(row.GetValue<uint64_t>(0));
		schema.uuid = row.GetValue<string>(1);
		schema.name = row.GetValue<Identifier>(2);
		schema.path = ReadPathOrParent(row, 3, base_data_path, separator);
		if (supports_v1_1_metadata && !row.IsNull(5)) {
			schema.parent_id = SchemaIndex(row.GetValue<uint64_t>(5));
		}
		schema_map[schema.id] = catalog.schemas.size();
		catalog.schemas.push_back(std::move(schema));
	}

	static const vector<pair<string, string>> TAG_FIELDS = {
	    {"key", "key"},
	    {"value", "value"},
	};
	static const vector<pair<string, string>> INLINED_DATA_TABLES_FIELDS = {
	    {"name", "table_name"},
	    {"schema_version", "schema_version"},
	};
	static const vector<pair<string, string>> VIEW_COLUMN_TAG_FIELDS = {
	    {"column_name", "column_name"},
	    {"key", "key"},
	    {"value", "value"},
	};

	auto in_chain = BirthChainFilter(row_visibility, chain, "inlined_data_tables");
	// load the table information
	result = query_executor(
	    snapshot, StringUtil::Format(R"(
SELECT schema_id, tbl.table_id, table_uuid::VARCHAR, table_name,
	(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_tag tag
		WHERE object_id=table_id AND
		      %s
	) AS tag,
	(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_inlined_data_tables inlined_data_tables
		WHERE inlined_data_tables.table_id = tbl.table_id%s
	) AS inlined_data_tables,
	path, path_is_relative,
	col.column_id, column_name, column_type, initial_default, default_value, nulls_allowed, parent_column,
	(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_column_tag col_tag
		WHERE col_tag.table_id=tbl.table_id AND col_tag.column_id=col.column_id AND
		      %s
	) AS column_tags, default_value_type
FROM {METADATA_CATALOG}.ducklake_table tbl
LEFT JOIN (
	SELECT *
	FROM {METADATA_CATALOG}.ducklake_column col
	WHERE %s
) col USING (table_id)
WHERE %s
ORDER BY table_id ASC, parent_column ASC NULLS FIRST, column_order ASC
)",
	                                 ListAggregation(TAG_FIELDS), LiveRowFilter(row_visibility, chain, "tag", "tag"),
	                                 ListAggregation(INLINED_DATA_TABLES_FIELDS), in_chain, ListAggregation(TAG_FIELDS),
	                                 LiveRowFilter(row_visibility, chain, "col_tag", "column_tag"),
	                                 LiveRowFilter(row_visibility, chain, "col", "column"),
	                                 LiveRowFilter(row_visibility, chain, "tbl", "table")));
	result->ThrowIfError("Failed to get table information from DuckLake: ");
	const idx_t COLUMN_INDEX_START = 8;
	auto &tables = catalog.tables;
	// child indexes from the root column to each column, stable since children are only appended
	unordered_map<idx_t, vector<idx_t>> column_paths;
	for (auto &row : *result) {
		auto table_id = TableIndex(row.GetValue<uint64_t>(1));

		// check if this column belongs to the current table or not
		if (tables.empty() || tables.back().id != table_id) {
			// new table
			DuckLakeTableInfo table_info;
			table_info.id = table_id;
			table_info.schema_id = SchemaIndex(row.GetValue<uint64_t>(0));
			table_info.uuid = row.GetValue<string>(2);
			table_info.name = row.GetValue<Identifier>(3);
			if (!row.IsNull(4)) {
				auto tags = row.GetValue<Value>(4);
				table_info.tags = LoadTags(tags);
			}
			if (!row.IsNull(5)) {
				auto inlined_data_tables = row.GetValue<Value>(5);
				table_info.inlined_data_tables = LoadInlinedDataTables(inlined_data_tables);
			}
			// find the schema
			auto schema_entry = schema_map.find(table_info.schema_id);
			if (schema_entry == schema_map.end()) {
				throw InvalidInputException(
				    "Failed to load DuckLake - table with id %d references schema id %d that does not exist",
				    table_info.id.index, table_info.schema_id.index);
			}
			auto &schema = catalog.schemas[schema_entry->second];
			table_info.path = ReadPathOrParent(row, 6, schema.path, separator);
			tables.push_back(std::move(table_info));
			column_paths.clear();
		}
		auto &table_entry = tables.back();
		if (row.GetValue<Value>(COLUMN_INDEX_START).IsNull()) {
			throw InvalidInputException("Failed to load DuckLake - Table entry %s does not have any columns",
			                            table_entry.name);
		}
		DuckLakeColumnInfo column_info;
		column_info.id = FieldIndex(row.GetValue<uint64_t>(COLUMN_INDEX_START));
		column_info.name = row.GetValue<Identifier>(COLUMN_INDEX_START + 1);
		column_info.type = row.GetValue<string>(COLUMN_INDEX_START + 2);
		if (!row.IsNull(COLUMN_INDEX_START + 3)) {
			column_info.initial_default = Value(row.GetValue<string>(COLUMN_INDEX_START + 3));
		}
		if (!row.IsNull(COLUMN_INDEX_START + 4)) {
			auto value = row.GetValue<string>(COLUMN_INDEX_START + 4);
			if (value == "NULL") {
				column_info.default_value = Value();
			} else {
				column_info.default_value = Value(value);
			}
		}
		if (!row.IsNull(COLUMN_INDEX_START + 8)) {
			column_info.default_value_type = row.GetValue<string>(COLUMN_INDEX_START + 8);
		}
		column_info.nulls_allowed = row.GetValue<bool>(COLUMN_INDEX_START + 5);
		if (!row.IsNull(COLUMN_INDEX_START + 7)) {
			auto tags = row.GetValue<Value>(COLUMN_INDEX_START + 7);
			column_info.tags = LoadTags(tags);
		}

		vector<idx_t> column_path;
		if (row.IsNull(COLUMN_INDEX_START + 6)) {
			// base column - add the column to this table
			column_path.push_back(table_entry.columns.size());
			column_paths.emplace(column_info.id.index, std::move(column_path));
			table_entry.columns.push_back(std::move(column_info));
		} else {
			auto parent_id = FieldIndex(row.GetValue<idx_t>(COLUMN_INDEX_START + 6));
			auto parent_path = column_paths.find(parent_id.index);
			if (parent_path == column_paths.end()) {
				throw InvalidInputException("Failed to load DuckLake - Could not find parent column for column %s",
				                            column_info.name);
			}
			auto &parent = GetColumnByPath(table_entry.columns, parent_path->second);
			column_path = parent_path->second;
			column_path.push_back(parent.children.size());
			column_paths.emplace(column_info.id.index, std::move(column_path));
			parent.children.push_back(std::move(column_info));
		}
	}
	// load view information
	auto view_column_tags_select =
	    supports_v1_1_metadata ? StringUtil::Format(R"(,
	(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_view_column_tag vct
		WHERE vct.view_id=view.view_id AND
		      %s
	) AS view_column_tags)",
	                                                ListAggregation(VIEW_COLUMN_TAG_FIELDS),
	                                                LiveRowFilter(row_visibility, chain, "vct", "view_column_tag"))
	                           : ",\n\tNULL AS view_column_tags";
	result = query_executor(
	    snapshot, StringUtil::Format(R"(
SELECT view_id, view_uuid, schema_id, view_name, dialect, sql, column_aliases,
	(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_tag tag
		WHERE object_id=view_id AND
		      %s
	) AS tag%s
FROM {METADATA_CATALOG}.ducklake_view view
WHERE %s
)",
	                                 ListAggregation(TAG_FIELDS), LiveRowFilter(row_visibility, chain, "tag", "tag"),
	                                 view_column_tags_select, LiveRowFilter(row_visibility, chain, "view", "view")));
	result->ThrowIfError("Failed to get view information from DuckLake: ");
	auto &views = catalog.views;
	for (auto &row : *result) {
		DuckLakeViewInfo view_info;
		view_info.id = TableIndex(row.GetValue<uint64_t>(0));
		view_info.uuid = row.GetValue<string>(1);
		view_info.schema_id = SchemaIndex(row.GetValue<uint64_t>(2));
		view_info.name = row.GetValue<Identifier>(3);
		view_info.dialect = row.GetValue<string>(4);
		view_info.sql = row.GetValue<string>(5);
		if (!row.IsNull(6)) {
			view_info.column_aliases = StringsToIdentifiers(DuckLakeUtil::ParseQuotedList(row.GetValue<string>(6)));
		}
		if (!row.IsNull(7)) {
			auto tags = row.GetValue<Value>(7);
			view_info.tags = LoadTags(tags);
		}
		if (!row.IsNull(8)) {
			view_info.column_tags = LoadViewColumnTags(row.GetValue<Value>(8));
		}
		views.push_back(std::move(view_info));
	}

	static const vector<pair<string, string>> MACRO_PARAM_FIELDS = {{"parameter_name", "parameter_name"},
	                                                                {"parameter_type", "parameter_type"},
	                                                                {"default_value", "default_value"},
	                                                                {"default_value_type", "default_value_type"}};
	auto macro_param_query = StringUtil::Format(R"(
		(
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_macro_parameters
		WHERE ducklake_macro_impl.macro_id = ducklake_macro_parameters.macro_id
		AND ducklake_macro_impl.impl_id = ducklake_macro_parameters.impl_id
		)
	)",
	                                            ListAggregation(MACRO_PARAM_FIELDS, "column_id ASC"));
	const vector<pair<string, string>> MACRO_IMPL_FIELDS = {
	    {"dialect", "dialect"}, {"sql", "sql"}, {"type", "type"}, {"params", macro_param_query}};

	// load macro information
	result =
	    query_executor(snapshot, StringUtil::Format(R"(
SELECT schema_id, ducklake_macro.macro_id, macro_name, (
		SELECT %s
		FROM {METADATA_CATALOG}.ducklake_macro_impl
		WHERE ducklake_macro.macro_id = ducklake_macro_impl.macro_id
	) AS impl
FROM {METADATA_CATALOG}.ducklake_macro
WHERE  %s
)",
	                                                ListAggregation(MACRO_IMPL_FIELDS, "impl_id ASC"),
	                                                LiveRowFilter(row_visibility, chain, "ducklake_macro", "macro")));
	result->ThrowIfError("Failed to get macro information from DuckLake: ");
	auto &macros = catalog.macros;
	for (auto &row : *result) {
		DuckLakeMacroInfo macro_info;
		macro_info.schema_id = SchemaIndex(row.GetValue<uint64_t>(0));
		macro_info.macro_id = MacroIndex(row.GetValue<uint64_t>(1));
		macro_info.macro_name = row.GetValue<Identifier>(2);
		// a macro without a row in ducklake_macro_impl has no list
		if (!row.IsNull(3)) {
			auto macro_implementations = row.GetValue<Value>(3);
			macro_info.implementations = LoadMacroImplementations(macro_implementations);
		}
		macros.push_back(std::move(macro_info));
	}

	// load partition information
	result = query_executor(snapshot, StringUtil::Format(R"(
SELECT partition_id, part.table_id, partition_key_index, column_id, transform
FROM {METADATA_CATALOG}.ducklake_partition_info part
JOIN {METADATA_CATALOG}.ducklake_partition_column part_col USING (partition_id)
WHERE %s
ORDER BY part.table_id ASC, partition_id ASC, partition_key_index ASC
)",
	                                                     LiveRowFilter(row_visibility, chain, "part", "partition")));
	result->ThrowIfError("Failed to get partition information from DuckLake: ");
	auto &partitions = catalog.partitions;
	for (auto &row : *result) {
		auto partition_id = row.GetValue<uint64_t>(0);
		auto table_id = TableIndex(row.GetValue<uint64_t>(1));

		if (partitions.empty() || partitions.back().table_id != table_id) {
			DuckLakePartitionInfo partition_info;
			partition_info.id = partition_id;
			partition_info.table_id = table_id;
			partitions.push_back(std::move(partition_info));
		}
		auto &partition_entry = partitions.back();

		DuckLakePartitionFieldInfo partition_field;
		partition_field.partition_key_index = row.GetValue<uint64_t>(2);
		partition_field.field_id = FieldIndex(row.GetValue<uint64_t>(3));
		partition_field.transform = row.GetValue<string>(4);
		partition_entry.fields.push_back(std::move(partition_field));
	}

	// load sort information
	result = query_executor(snapshot, StringUtil::Format(R"(
SELECT sort.sort_id, sort.table_id, sort_expr.sort_key_index, sort_expr.expression, sort_expr.dialect, sort_expr.sort_direction, sort_expr.null_order
FROM {METADATA_CATALOG}.ducklake_sort_info sort
JOIN {METADATA_CATALOG}.ducklake_sort_expression sort_expr USING (sort_id)
WHERE %s
ORDER BY sort.table_id ASC, sort.sort_id ASC, sort_expr.sort_key_index ASC
)",
	                                                     LiveRowFilter(row_visibility, chain, "sort", "sort")));
	result->ThrowIfError("Failed to get sort information from DuckLake: ");
	auto &sorts = catalog.sorts;
	for (auto &row : *result) {
		auto sort_id = row.GetValue<uint64_t>(0);
		auto table_id = TableIndex(row.GetValue<uint64_t>(1));

		if (sorts.empty() || sorts.back().table_id != table_id) {
			DuckLakeSortInfo sort_info;
			sort_info.id = sort_id;
			sort_info.table_id = table_id;
			sorts.push_back(std::move(sort_info));
		}
		auto &sort_entry = sorts.back();

		DuckLakeSortFieldInfo sort_field;
		sort_field.sort_key_index = row.GetValue<uint64_t>(2);
		sort_field.expression = row.GetValue<string>(3);
		sort_field.dialect = row.GetValue<string>(4);

		auto sort_direction_str = row.GetValue<string>(5);
		sort_field.sort_direction =
		    (StringUtil::CIEquals(sort_direction_str, "DESC") ? OrderType::DESCENDING : OrderType::ASCENDING);

		auto null_order_str = row.GetValue<string>(6);
		sort_field.null_order = (StringUtil::CIEquals(null_order_str, "NULLS_FIRST") ? OrderByNullType::NULLS_FIRST
		                                                                             : OrderByNullType::NULLS_LAST);
		sort_entry.fields.push_back(std::move(sort_field));
	}

	return catalog;
}

static void TransformGlobalStatsRow(const QueryResultRow &row, vector<DuckLakeGlobalStatsInfo> &global_stats,
                                    idx_t from_column = 0, bool has_exactness = false) {
	auto table_id = TableIndex(row.GetValue<uint64_t>(0 + from_column));

	if (global_stats.empty() || global_stats.back().table_id != table_id) {
		DuckLakeGlobalStatsInfo new_entry;
		new_entry.table_id = table_id;
		new_entry.initialized = true;
		new_entry.record_count_unknown = row.IsNull(2 + from_column);
		new_entry.record_count = new_entry.record_count_unknown ? 0 : row.GetValue<uint64_t>(2 + from_column);
		new_entry.next_row_id = row.GetValue<uint64_t>(3 + from_column);
		new_entry.missing_table_size = row.IsNull(4 + from_column);
		new_entry.table_size_bytes = new_entry.missing_table_size ? 0 : row.GetValue<uint64_t>(4 + from_column);
		global_stats.push_back(std::move(new_entry));
	}

	auto &stats_entry = global_stats.back();

	if (row.IsNull(1 + from_column)) {
		// table_stats row with no matching ducklake_table_column_stats row, we keep the
		// table-level stats (record_count/next_row_id) without adding a column-stats entry.
		return;
	}

	DuckLakeGlobalColumnStatsInfo column_stats;
	column_stats.column_id = FieldIndex(row.GetValue<uint64_t>(1 + from_column));

	const idx_t COLUMN_STATS_START = 5 + from_column;
	column_stats.has_contains_null = TryReadValue(row, COLUMN_STATS_START, column_stats.contains_null);
	column_stats.has_contains_nan = TryReadValue(row, COLUMN_STATS_START + 1, column_stats.contains_nan);
	column_stats.has_min = TryReadValue(row, COLUMN_STATS_START + 2, column_stats.min_val);
	column_stats.has_max = TryReadValue(row, COLUMN_STATS_START + 3, column_stats.max_val);
	column_stats.has_extra_stats = TryReadValue(row, COLUMN_STATS_START + 4, column_stats.extra_stats);
	if (has_exactness) {
		column_stats.min_is_exact = OptBoolFalse(row, COLUMN_STATS_START + 5);
		column_stats.max_is_exact = OptBoolFalse(row, COLUMN_STATS_START + 6);
	}

	stats_entry.column_stats.push_back(std::move(column_stats));
}

bool DuckLakeMetadataManager::ResultHasColumn(QueryResult &result, const string &name) {
	for (auto &col_name : result.GetNames()) {
		if (col_name == name) {
			return true;
		}
	}
	return false;
}

static string TableStatsQuery(const string &select_list, bool include_column_stats,
                              const vector<TableIndex> &table_ids = {}) {
	string table_filter;
	if (!table_ids.empty()) {
		table_filter = "WHERE table_id IN (" + GenerateIDList(table_ids) + ")\n";
	}
	auto query = "\nSELECT " + select_list + "\nFROM {METADATA_CATALOG}.ducklake_table_stats\n";
	if (include_column_stats && table_filter.empty()) {
		query += "LEFT JOIN {METADATA_CATALOG}.ducklake_table_column_stats USING (table_id)\n";
	} else if (include_column_stats) {
		// the join does not pass the filter on to the column stats, so a scan of them filters on its own
		query += "LEFT JOIN (SELECT * FROM {METADATA_CATALOG}.ducklake_table_column_stats " + table_filter +
		         ") ducklake_table_column_stats USING (table_id)\n";
	}
	query += table_filter;
	if (include_column_stats) {
		query += "ORDER BY table_id ASC\n";
	}
	return query + ";\n";
}

string DuckLakeMetadataManager::ReadRowCountersSql(const vector<TableIndex> &table_ids) {
	return TableStatsQuery("table_id, next_row_id", false, table_ids);
}

string DuckLakeMetadataManager::GlobalTableStatsQuery(bool include_exactness, const vector<TableIndex> &table_ids) {
	string select_list =
	    "table_id, column_id, record_count, next_row_id, file_size_bytes, contains_null, contains_nan, min_value, "
	    "max_value, extra_stats";
	if (include_exactness) {
		select_list += ", min_is_exact, max_is_exact";
	}
	return TableStatsQuery(select_list, true, table_ids);
}

vector<DuckLakeGlobalStatsInfo> DuckLakeMetadataManager::ParseGlobalTableStats(QueryResult &result) {
	result.ThrowIfError("Failed to get global stats information from DuckLake: ");
	vector<DuckLakeGlobalStatsInfo> global_stats;
	bool has_exactness = ResultHasColumn(result, "min_is_exact");
	for (auto &row : result) {
		TransformGlobalStatsRow(row, global_stats, 0, has_exactness);
	}
	return global_stats;
}

void DuckLakeMetadataManager::FillMissingTableSizes(vector<DuckLakeGlobalStatsInfo> &stats,
                                                    const std::function<unique_ptr<QueryResult>(string)> &executor,
                                                    const string &data_files) {
	vector<TableIndex> table_ids;
	for (auto &entry : stats) {
		if (entry.missing_table_size) {
			table_ids.push_back(entry.table_id);
		}
	}
	if (table_ids.empty()) {
		return;
	}
	auto result = executor(StringUtil::Format(R"(
SELECT table_id, SUM(file_size_bytes)
FROM %s
WHERE end_snapshot IS NULL AND table_id IN (%s)
GROUP BY table_id;)",
	                                          data_files, GenerateIDList(table_ids)));
	result->ThrowIfError("Failed to get the table sizes from DuckLake: ");
	map<TableIndex, idx_t> table_sizes;
	for (auto &row : *result) {
		table_sizes.emplace(TableIndex(row.GetValue<idx_t>(0)), row.GetValue<idx_t>(1));
	}
	for (auto &entry : stats) {
		auto table_size = table_sizes.find(entry.table_id);
		if (entry.missing_table_size && table_size != table_sizes.end()) {
			entry.table_size_bytes = table_size->second;
		}
	}
}

vector<DuckLakeGlobalStatsInfo> DuckLakeMetadataManager::GetGlobalTableStats(DuckLakeSnapshot snapshot,
                                                                             const vector<TableIndex> &table_ids) {
	auto result = Query(snapshot, GlobalTableStatsQuery(transaction.GetCatalog().SupportsV1_1Metadata(), table_ids));
	auto global_stats = ParseGlobalTableStats(*result);
	FillMissingTableSizes(
	    global_stats, [&](string query) { return Query(snapshot, query); }, DataFiles());
	return global_stats;
}

map<TableIndex, idx_t> DuckLakeMetadataManager::GetTableRecordCounts(DuckLakeSnapshot snapshot) {
	auto result = Query(snapshot, TableStatsQuery("table_id, record_count", false));
	result->ThrowIfError("Failed to get table record counts from DuckLake: ");
	map<TableIndex, idx_t> record_counts;
	for (auto &row : *result) {
		if (row.IsNull(1)) {
			continue;
		}
		record_counts.emplace(TableIndex(row.GetValue<idx_t>(0)), row.GetValue<idx_t>(1));
	}
	return record_counts;
}

string DuckLakeMetadataManager::GetFileSelectList(const string &prefix) {
	static const vector<string> column_list {
	    "path", "path_is_relative", "file_size_bytes", "footer_size", "encryption_key",
	};

	auto count = column_list.size();
	if (!IsEncrypted()) {
		count -= 1;
	}

	auto result = StringUtil::Join(column_list, count, ", ", [&prefix](const string &column) {
		return prefix + "." + column + " AS " + prefix + "_" + column;
	});

	return result;
}

//! The row count and the row group count of a file, the row group count only exists in the metadata of DuckLake 1.1
string DuckLakeMetadataManager::GetFileCountsSelectList(const string &prefix, const string &row_count_column) {
	if (!read_file_counts) {
		return string();
	}
	auto row_group_count =
	    transaction.GetCatalog().SupportsV1_1Metadata() ? prefix + ".row_group_count" : string("CAST(NULL AS BIGINT)");
	return StringUtil::Format(", %s.%s AS %s_row_count, %s AS %s_row_group_count", prefix, row_count_column, prefix,
	                          row_group_count, prefix);
}

string DuckLakeMetadataManager::GetDataFileSelectList(const string &prefix) {
	// the format DuckLake writes is returned as NULL, so the common case transfers no string
	return GetFileSelectList(prefix) +
	       StringUtil::Format(", CASE WHEN %s.file_format = 'parquet' THEN NULL ELSE %s.file_format END AS "
	                          "%s_unsupported_format",
	                          prefix, prefix, prefix) +
	       GetFileCountsSelectList(prefix, "record_count");
}

string DuckLakeMetadataManager::GetDeleteFileSelectList(const string &prefix) {
	return GetFileSelectList(prefix) + ", " + prefix + ".format AS " + prefix + "_format" +
	       GetFileCountsSelectList(prefix, "delete_count");
}

DuckLakeFileData DuckLakeMetadataManager::ReadFile(DuckLakeTableEntry &table, const QueryResultRow &row, idx_t &col_idx,
                                                   bool is_encrypted) {
	DuckLakeFileData data;
	if (row.IsNull(col_idx)) {
		// file is not there
		col_idx += 4;
		if (is_encrypted) {
			col_idx++;
		}
		return data;
	}
	data.path = FromRelativePath(ReadPath(row, col_idx), table.DataPath());
	col_idx += 2;
	data.file_size_bytes = row.GetValue<idx_t>(col_idx++);
	data.footer_size = OptIdx(row, col_idx++);
	if (is_encrypted) {
		if (row.IsNull(col_idx)) {
			throw InvalidInputException("Database is encrypted, but file %s does not have an encryption key",
			                            data.path);
		}
		data.encryption_key = Blob::FromBase64(row.GetValue<string>(col_idx++));
	}
	return data;
}

void DuckLakeMetadataManager::ReadFileCounts(const QueryResultRow &row, idx_t &col_idx, DuckLakeFileData &data) {
	if (!read_file_counts) {
		return;
	}
	data.row_count = OptIdx(row, col_idx++);
	data.row_group_count = OptIdx(row, col_idx++);
}

DuckLakeFileData DuckLakeMetadataManager::ReadDataFile(DuckLakeTableEntry &table, const QueryResultRow &row,
                                                       idx_t &col_idx, bool is_encrypted) {
	auto data = ReadFile(table, row, col_idx, is_encrypted);
	if (!row.IsNull(col_idx)) {
		auto file_format = row.GetValue<string>(col_idx);
		if (!StringUtil::CIEquals(file_format, "parquet")) {
			throw NotImplementedException("Unsupported data file format: %s", file_format);
		}
	}
	col_idx++;
	ReadFileCounts(row, col_idx, data);
	return data;
}

DuckLakeFileData DuckLakeMetadataManager::ReadDeleteFile(DuckLakeTableEntry &table, const QueryResultRow &row,
                                                         idx_t &col_idx, bool is_encrypted) {
	auto data = ReadFile(table, row, col_idx, is_encrypted);
	if (!row.IsNull(col_idx)) {
		data.format = DeleteFileFormatFromString(row.GetValue<string>(col_idx));
	}
	col_idx++;
	ReadFileCounts(row, col_idx, data);
	return data;
}

//! The name mapping of a file, none for a file that DuckLake wrote
static MappingIndex ReadMappingId(const QueryResultRow &row, idx_t &col_idx) {
	auto col = col_idx++;
	return row.IsNull(col) ? MappingIndex() : MappingIndex(row.GetValue<idx_t>(col));
}

static void SetSnapshotFilter(idx_t snapshot_bound, idx_t max_partial_file_snapshot,
                              DuckLakeFileListEntry &file_entry) {
	if (max_partial_file_snapshot <= snapshot_bound) {
		// every row of the file is dated at or below the bound
		return;
	}
	file_entry.snapshot_filter_max = snapshot_bound;
}

//! The CTE a column's stats are read from - definition, join and conditions must agree
static string StatsCteName(idx_t field_index) {
	return StringUtil::Format("col_%d_stats", field_index);
}

//! Reference a stats column through the join that brought it in
static string StatsColumn(const string &stats_alias, const string &stat) {
	return stats_alias + "." + stat;
}

//! The column of a stats CTE that holds the value found in a list
static string ListLookupName(idx_t list_index) {
	return StringUtil::Format("list_%d", list_index);
}

//! Whether a NaN can satisfy the filter, checked without evaluating it on one particular NaN
static bool FilterMayMatchNaN(const ExpressionFilter &filter, const LogicalType &type) {
	auto nan = Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()).DefaultCastAs(type);
	auto result = filter.CheckStatistics(BaseStatistics::FromConstant(nan));
	return result != FilterPropagateResult::FILTER_ALWAYS_FALSE &&
	       result != FilterPropagateResult::FILTER_FALSE_OR_NULL;
}

bool DuckLakeMetadataManager::ValueIsFinite(const Value &val) {
	if (!val.type().IsFloating()) {
		return true;
	}
	double constant_val = val.GetValue<double>();
	return Value::IsFinite(constant_val);
}

string DuckLakeMetadataManager::CastValueToTarget(const Value &val, const LogicalType &type) {
	if (type.IsNumeric() && ValueIsFinite(val)) {
		if (type.id() == LogicalTypeId::FLOAT) {
			// a bare number parses as DECIMAL or DOUBLE, which compare differently with FLOAT bounds
			return "CAST(" + val.ToString() + " AS FLOAT)";
		}
		return val.ToString();
	}
	// convert to a string
	return SQLString::ToString(val.ToString());
}

string DuckLakeMetadataManager::CastStatsToTarget(const string &stats, const LogicalType &type,
                                                  StatsCastType cast_type) {
	// we need to cast numerics and temporals for correct comparison
	if (!RequiresValueComparison(type)) {
		return stats;
	}
	auto cast = "TRY_CAST(" + stats + " AS " + type.ToString() + ")";
	if (cast_type == StatsCastType::ORDERING || !StatsBoundsRequireOffset(type)) {
		return cast;
	}
	// Local time bounds can change order across daylight saving transitions
	auto bound = StringUtil::Format(
	    "CASE WHEN regexp_matches(%s, ':[0-9]{2}(\\.[0-9]+)?[+-][0-9]{2}(:[0-9]{2})*$') THEN %s END", stats, cast);
	return BoundOrInfinity(bound, type.ToString(), cast_type);
}

string DuckLakeMetadataManager::BoundOrInfinity(const string &bound, const string &type_name, StatsCastType cast_type) {
	return StringUtil::Format("COALESCE(%s, CAST('%s' AS %s))", bound,
	                          cast_type == StatsCastType::MIN ? "-infinity" : "infinity", type_name);
}

string DuckLakeMetadataManager::GenerateConstantFilter(ExpressionType comparison_type, const Value &constant,
                                                       const LogicalType &type, unordered_set<string> &referenced_stats,
                                                       const string &stats_alias) {
	string constant_str;
	try {
		constant_str = CastValueToTarget(constant, type);
	} catch (ConversionException &) {
		// a timestamp outside the range its type can print
		return string();
	}
	auto min_value = CastStatsToTarget(StatsColumn(stats_alias, "min_value"), type, StatsCastType::MIN);
	auto max_value = CastStatsToTarget(StatsColumn(stats_alias, "max_value"), type, StatsCastType::MAX);
	if (constant_str.empty() || min_value.empty() || max_value.empty() || constant_str.find('\0') != string::npos) {
		return string();
	}
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
		// x = constant
		// this can only be true if "constant BETWEEN min AND max"
		referenced_stats.insert("min_value");
		referenced_stats.insert("max_value");
		return StringUtil::Format("%s BETWEEN %s AND %s", constant_str, min_value, max_value);
	case ExpressionType::COMPARE_NOTEQUAL:
		// x <> constant
		// this can only be false if "constant = min AND constant = max" (i.e. min = max = constant)
		referenced_stats.insert("min_value");
		referenced_stats.insert("max_value");
		return StringUtil::Format("NOT (%s = %s AND %s = %s)", min_value, constant_str, max_value, constant_str);
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		// x >= constant
		// this can only be true if "max >= C"
		referenced_stats.insert("max_value");
		return StringUtil::Format("%s >= %s", max_value, constant_str);
	case ExpressionType::COMPARE_GREATERTHAN:
		// x > constant
		// this can only be true if "max > C"
		referenced_stats.insert("max_value");
		return StringUtil::Format("%s > %s", max_value, constant_str);
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		// x <= constant
		// this can only be true if "min <= C"
		referenced_stats.insert("min_value");
		return StringUtil::Format("%s <= %s", min_value, constant_str);
	case ExpressionType::COMPARE_LESSTHAN:
		// x < constant
		// this can only be true if "min < C"
		referenced_stats.insert("min_value");
		return StringUtil::Format("%s < %s", min_value, constant_str);
	default:
		// unsupported
		return string();
	}
}

string DuckLakeMetadataManager::GenerateConstantFilterDouble(ExpressionType comparison_type, const Value &constant,
                                                             const LogicalType &type,
                                                             unordered_set<string> &referenced_stats,
                                                             const string &stats_alias) {
	// min and max bound the values that are not NaN, files with NaN are kept for the whole column filter
	if (Value::IsNan(constant.GetValue<double>())) {
		return comparison_type == ExpressionType::COMPARE_EQUAL ? "false" : string();
	}
	return GenerateConstantFilter(comparison_type, constant, type, referenced_stats, stats_alias);
}

//! A longer IN list is looked up once per file, which costs as much as comparing about this many values
static constexpr idx_t MAX_COMPARED_LIST_VALUES = 20;
//! Types that are compared as text need no casts, comparing this many of their values costs no more than a lookup
static constexpr idx_t MAX_COMPARED_LIST_TEXTS = 50;
//! The lists of one column that its CTE looks up, as each one takes time and memory for the values of all of them
static constexpr idx_t MAX_LIST_LOOKUPS = 100;

string DuckLakeMetadataManager::GenerateListFilter(const vector<Value> &values, CTERequirement &requirement,
                                                   const string &stats_alias) {
	string result;
	try {
		result = ListLookupCondition(values, requirement.lookups, stats_alias);
	} catch (ConversionException &) {
		// LCOV_EXCL_START
		// a timestamp outside the range its type can print
		return string();
		// LCOV_EXCL_STOP
	}
	if (!result.empty()) {
		requirement.referenced_stats.insert("min_value");
		requirement.referenced_stats.insert("max_value");
	}
	return result;
}

string DuckLakeMetadataManager::ListLookupCondition(const vector<Value> &values, StatsListLookups &lookups,
                                                    const string &stats_alias) {
	if (lookups.type.id() == LogicalTypeId::BLOB) {
		return string();
	}
	// numbers and infinity only have a common type as text
	vector<string> constants;
	for (auto &value : values) {
		constants.push_back(SQLString::ToString(value.ToString()));
	}
	// DuckDB can repeat a list in several filters, with its values in another order
	std::sort(constants.begin(), constants.end());
	auto list = StringUtil::Join(constants, ", ");
	if (list.find('\0') != string::npos) {
		return string();
	}
	auto &lists = lookups.lists;
	auto entry = std::find(lists.begin(), lists.end(), list);
	auto index = NumericCast<idx_t>(entry - lists.begin());
	if (entry == lists.end()) {
		if (index == MAX_LIST_LOOKUPS) {
			return string();
		}
		lists.push_back(std::move(list));
	}
	auto min_value = CastStatsToTarget(StatsColumn(stats_alias, "min_value"), lookups.type, StatsCastType::MIN);
	return StringUtil::Format("%s >= %s", StatsColumn(stats_alias, ListLookupName(index)), min_value);
}

string DuckLakeMetadataManager::GenerateFilterFromExpression(const Expression &expr, const LogicalType *type,
                                                             CTERequirement &requirement, const string &stats_alias,
                                                             bool &complete) {
	auto &referenced_stats = requirement.referenced_stats;
	auto constant_filter = [&](ExpressionType comparison_type, const Value &constant) {
		const auto &target_type = type ? *type : constant.type();
		switch (target_type.id()) {
		case LogicalTypeId::BLOB:
			return string();
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
			return GenerateConstantFilterDouble(comparison_type, constant, target_type, referenced_stats, stats_alias);
		default:
			return GenerateConstantFilter(comparison_type, constant, target_type, referenced_stats, stats_alias);
		}
	};
	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		ExpressionType comparison_type;
		auto constant_expr = ExpressionFilter::TryGetColumnConstantComparison(comparison, comparison_type);
		if (!constant_expr) {
			return string();
		}
		return constant_filter(comparison_type, constant_expr->GetValue());
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op_expr = expr.Cast<BoundOperatorExpression>();
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
			if (op_expr.GetChildren().size() != 1 ||
			    !ExpressionFilter::IsSimpleFilterColumnRef(*op_expr.GetChildren()[0])) {
				return string();
			}
			referenced_stats.insert("null_count");
			return StatsColumn(stats_alias, "null_count") + " > 0";
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			if (op_expr.GetChildren().size() != 1 ||
			    !ExpressionFilter::IsSimpleFilterColumnRef(*op_expr.GetChildren()[0])) {
				return string();
			}
			referenced_stats.insert("value_count");
			return StatsColumn(stats_alias, "value_count") + " > 0";
		case ExpressionType::COMPARE_IN: {
			if (op_expr.GetChildren().size() < 2 ||
			    !ExpressionFilter::IsSimpleFilterColumnRef(*op_expr.GetChildren()[0])) {
				return string();
			}
			vector<Value> values;
			for (idx_t i = 1; i < op_expr.GetChildren().size(); i++) {
				auto &child = *op_expr.GetChildren()[i];
				if (child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return string();
				}
				auto &constant_value = child.Cast<BoundConstantExpression>().GetValue();
				if (constant_value.IsNull()) {
					return string();
				}
				// the bounds leave NaN out, files with NaN are kept for the whole column filter
				if (!constant_value.type().IsFloating() || !Value::IsNan(constant_value.GetValue<double>())) {
					values.push_back(constant_value);
				}
			}
			if (values.empty()) {
				return "false";
			}
			const auto max_compared_values =
			    RequiresValueComparison(requirement.lookups.type) ? MAX_COMPARED_LIST_VALUES : MAX_COMPARED_LIST_TEXTS;
			if (values.size() > max_compared_values) {
				auto list_filter = GenerateListFilter(values, requirement, stats_alias);
				if (!list_filter.empty()) {
					return list_filter;
				}
			}
			string result;
			for (auto &value : values) {
				auto next_filter = constant_filter(ExpressionType::COMPARE_EQUAL, value);
				if (next_filter.empty()) {
					return string();
				}
				if (!result.empty()) {
					result += " OR ";
				}
				result += "(" + next_filter + ")";
			}
			return result;
		}
		default:
			return string();
		}
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		string result;
		const auto conjunction_type = expr.GetExpressionType();
		auto outer_stats = referenced_stats;
		const auto outer_list_count = requirement.lookups.lists.size();
		for (auto &child : conjunction.GetChildren()) {
			auto child_str = GenerateFilterFromExpression(*child, type, requirement, stats_alias, complete);
			if (child_str.empty()) {
				if (conjunction_type == ExpressionType::CONJUNCTION_OR) {
					// the other branches are left out as well and need nothing
					referenced_stats = std::move(outer_stats);
					requirement.lookups.lists.resize(outer_list_count);
					return string();
				}
				complete = false;
				continue;
			}
			if (!result.empty()) {
				result += conjunction_type == ExpressionType::CONJUNCTION_OR ? " OR " : " AND ";
			}
			// AND and OR are associative, so a same-type child can be spliced in rather than nested.
			// DuckDB hands these to us as left-deep chains, and the parser recurses over the parens.
			if (child->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
			    child->GetExpressionType() == conjunction_type) {
				result += child_str;
			} else {
				result += "(" + child_str + ")";
			}
		}
		return result;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto optional_child = ExpressionFilter::GetOptionalFilterChild(expr);
		return optional_child ? GenerateFilterFromExpression(*optional_child, type, requirement, stats_alias, complete)
		                      : string();
	}
	default:
		return string();
	}
}

string DuckLakeMetadataManager::GenerateFilterPushdown(const ExpressionFilter &filter, CTERequirement &requirement,
                                                       const string &stats_alias, bool &complete) {
	if (!filter.expr) {
		// LCOV_EXCL_START
		return string();
		// LCOV_EXCL_STOP
	}
	return GenerateFilterFromExpression(*filter.expr, nullptr, requirement, stats_alias, complete);
}

//! Register the stats a column CTE must project - a tree may reference the same column from several
//! leaves, each asking for its own stats
static void AddCTERequirement(map<idx_t, CTERequirement> &requirements, idx_t column_field_index,
                              const unordered_set<string> &referenced_stats) {
	auto entry = requirements.find(column_field_index);
	if (entry == requirements.end()) {
		requirements.emplace(column_field_index, CTERequirement(column_field_index, referenced_stats));
		return;
	}
	entry->second.referenced_stats.insert(referenced_stats.begin(), referenced_stats.end());
}

string DuckLakeMetadataManager::GenerateColumnFilterCondition(const ColumnFilterInfo &column_filter,
                                                              FilterSQLResult &result, bool &complete) {
	auto cte_name = StatsCteName(column_filter.column_field_index);

	CTERequirement requirement(column_filter.column_field_index, {});
	auto &referenced_stats = requirement.referenced_stats;
	// a copy, so that a condition that is left out adds no lists
	auto entry = result.required_ctes.find(column_filter.column_field_index);
	if (entry != result.required_ctes.end()) {
		requirement.lookups = entry->second.lookups;
	}
	requirement.lookups.type = column_filter.column_type;
	complete = true;
	auto filter_condition = GenerateFilterPushdown(*column_filter.table_filter, requirement, cte_name, complete);

	if (filter_condition.empty()) {
		return string();
	}
	if (referenced_stats.count("null_count") > 0) {
		if (!FileStatsShowNulls(column_filter.column_type)) {
			return string();
		}
		// TIMETZ counts without bounds may be unreliable
		if (!StoredStatsShowNulls(column_filter.column_type)) {
			referenced_stats.insert("min_value");
		}
	}
	if (!DuckLakeColumnStats::BoundsAreTrusted(column_filter.column_type) &&
	    (referenced_stats.count("min_value") > 0 || referenced_stats.count("max_value") > 0)) {
		return string();
	}

	string null_checks;
	for (const auto &stat : referenced_stats) {
		null_checks += StatsColumn(cte_name, stat) + " IS NULL OR ";
	}
	string nan_check;
	if (column_filter.column_type.IsFloating() &&
	    FilterMayMatchNaN(*column_filter.table_filter, column_filter.column_type)) {
		auto contains_nan = StatsColumn(cte_name, "contains_nan");
		nan_check = " OR " + contains_nan + " IS NULL OR " + contains_nan;
		referenced_stats.insert("contains_nan");
	}

	// a filter that a NULL row can satisfy must not prune files that only hold NULLs, even though their
	// min/max are absent - only a purely value-based filter may use the guard
	const bool matches_null_rows = referenced_stats.count("null_count") > 0;
	const bool needs_value_count_guard =
	    !matches_null_rows && (referenced_stats.count("min_value") > 0 || referenced_stats.count("max_value") > 0 ||
	                           referenced_stats.count("contains_nan") > 0);
	if (needs_value_count_guard) {
		referenced_stats.insert("value_count");
	}

	string condition;
	// Files that have no stats entry for this column (i.e., written before the column was added) join to
	// NULL and must NOT be pruned, we cannot determine filter satisfaction without stats.
	if (needs_value_count_guard) {
		auto value_count = StatsColumn(cte_name, "value_count");
		condition = StringUtil::Format("(%s.data_file_id IS NULL OR ((%s IS NULL OR %s > 0) AND (%s(%s)%s)))",
		                               cte_name.c_str(), value_count.c_str(), value_count.c_str(), null_checks.c_str(),
		                               filter_condition.c_str(), nan_check.c_str());
	} else {
		condition = StringUtil::Format("(%s.data_file_id IS NULL OR (%s(%s)%s))", cte_name.c_str(), null_checks.c_str(),
		                               filter_condition.c_str(), nan_check.c_str());
	}

	AddCTERequirement(result.required_ctes, column_filter.column_field_index, referenced_stats);
	result.required_ctes.at(column_filter.column_field_index).lookups = std::move(requirement.lookups);
	return condition;
}

string DuckLakeMetadataManager::GenerateFilterTreeCondition(const DuckLakeFilterNode &node, FilterSQLResult &result,
                                                            bool splice_into_parent) {
	if (node.type == DuckLakeFilterNodeType::MATCH_NONE) {
		return "1=0";
	}
	if (node.type == DuckLakeFilterNodeType::COLUMN_FILTER) {
		bool complete;
		return GenerateColumnFilterCondition(*node.column_filter, result, complete);
	}
	const bool is_or = node.type == DuckLakeFilterNodeType::CONJUNCTION_OR;
	map<idx_t, CTERequirement> outer_ctes;
	if (is_or) {
		outer_ctes = result.required_ctes;
	}
	string condition;
	for (const auto &child : node.children) {
		auto child_condition = GenerateFilterTreeCondition(*child, result, child->type == node.type);
		if (child_condition.empty()) {
			// a branch we cannot express prunes nothing, so the whole disjunction prunes nothing and needs no stats
			if (is_or) {
				result.required_ctes = std::move(outer_ctes);
				return string();
			}
			continue;
		}
		if (!condition.empty()) {
			condition += is_or ? " OR " : " AND ";
		}
		condition += child_condition;
	}
	if (condition.empty()) {
		return string();
	}
	return splice_into_parent ? condition : "(" + condition + ")";
}

FilterSQLResult DuckLakeMetadataManager::ConvertFilterPushdownToSQL(const FilterPushdownInfo &filter_info) {
	FilterSQLResult result;
	string conditions;

	for (const auto &entry : filter_info.column_filters) {
		bool complete;
		auto condition = GenerateColumnFilterCondition(entry.second, result, complete);
		if (condition.empty() || !complete) {
			result.unexpressed_columns.insert(entry.first);
		}
		if (condition.empty()) {
			continue;
		}
		if (!conditions.empty()) {
			conditions += "\n  AND ";
		}
		conditions += condition;
	}

	for (const auto &tree : filter_info.filter_trees) {
		auto condition = GenerateFilterTreeCondition(*tree.root, result);
		if (condition.empty()) {
			continue;
		}
		if (!conditions.empty()) {
			conditions += " AND ";
		}
		conditions += condition;
	}

	result.where_conditions = conditions;
	return result;
}

//! Add the largest value of each list up to the maximum of a file, which the stats name bound
static string AddListLookups(const string &stats, const StatsListLookups &lookups) {
	string found_values;
	vector<string> lists;
	for (idx_t i = 0; i < lookups.lists.size(); i++) {
		found_values +=
		    StringUtil::Format(",\n    MAX(bound) FILTER (WHERE list = %d) OVER (ORDER BY bound ASC NULLS FIRST) AS %s",
		                       i, ListLookupName(i));
		lists.push_back(StringUtil::Format("(%d, [%s])", i, lookups.lists[i]));
	}
	auto list_type = RequiresValueComparison(lookups.type) ? lookups.type.ToString() : "VARCHAR";
	// one sort of the values among the maximums serves all lists
	return StringUtil::Format(R"(  SELECT *%s
  FROM (
%s  UNION ALL BY NAME
  SELECT list, UNNEST(CAST(listed AS %s[])) AS bound
  FROM (VALUES %s) lists(list, listed))
  QUALIFY data_file_id IS NOT NULL
)",
	                          found_values, stats, list_type, StringUtil::Join(lists, ", "));
}

string DuckLakeMetadataManager::GenerateFileColumnStatsCTEBody(const CTERequirement &req, TableIndex table_id,
                                                               const string &metadata_table_prefix,
                                                               const string &file_ids) {
	string select_list = "data_file_id";
	for (const auto &stat : req.referenced_stats) {
		if (stat == "value_count" || stat == "null_count") {
			// every row of a file counts as a value or a NULL, so zero counts of both are unknown
			select_list += StringUtil::Format(
			    ", CASE WHEN value_count = 0 AND null_count = 0 THEN NULL ELSE %s END AS %s", stat, stat);
			continue;
		}
		select_list += ", " + stat;
	}
	auto &lookups = req.lookups;
	if (!lookups.lists.empty()) {
		select_list += ", " + CastStatsToTarget("max_value", lookups.type, StatsCastType::MAX) + " AS bound";
	}
	auto stats = StringUtil::Format("  SELECT %s\n"
	                                "  FROM %s.ducklake_file_column_stats\n"
	                                "  WHERE column_id = %d AND table_id = %d%s\n",
	                                select_list, metadata_table_prefix, req.column_field_index, table_id.index,
	                                FileIdFilter("data_file_id", file_ids));
	return lookups.lists.empty() ? stats : AddListLookups(stats, lookups);
}

string DuckLakeMetadataManager::GenerateStatsJoinList(const map<idx_t, CTERequirement> &requirements) {
	string result;
	for (const auto &entry : requirements) {
		auto cte_name = StatsCteName(entry.first);
		result += StringUtil::Format("\nLEFT JOIN %s ON %s.data_file_id = data.data_file_id", cte_name.c_str(),
		                             cte_name.c_str());
	}
	return result;
}

string DuckLakeMetadataManager::GenerateCTESectionFromRequirements(const map<idx_t, CTERequirement> &requirements,
                                                                   TableIndex table_id,
                                                                   const string &metadata_table_prefix,
                                                                   const PartitionFiles &partition_files,
                                                                   const string &live_files) {
	vector<string> ctes;
	if (!partition_files.cte.empty()) {
		ctes.push_back(partition_files.cte);
	}
	if (!live_files.empty()) {
		ctes.push_back("live_files AS (\n" + live_files + ")");
	}
	// a single stats join is planned well either way
	auto cte_keyword = requirements.size() > 1 && MaterializeStatsCTEs() ? " AS MATERIALIZED (\n" : " AS (\n";
	for (const auto &entry : requirements) {
		const auto &req = entry.second;
		auto is_settled = partition_files.settled_columns.count(req.column_field_index) > 0;
		auto file_ids = is_settled ? partition_files.unsettled_file_ids : partition_files.file_ids;
		if (!req.lookups.lists.empty()) {
			// the maximums of files that only older snapshots hold would be sorted as well
			file_ids = "SELECT data_file_id FROM live_files WHERE TRUE" + FileIdFilter("data_file_id", file_ids);
		}
		ctes.push_back(StatsCteName(req.column_field_index) + cte_keyword +
		               GenerateFileColumnStatsCTEBody(req, table_id, metadata_table_prefix, file_ids) + ")");
	}
	if (ctes.empty()) {
		return "";
	}
	return "WITH " + StringUtil::Join(ctes, ",\n") + "\n";
}

bool DuckLakeMetadataManager::MaterializeStatsCTEs() const {
	// each CTE is referenced by exactly one join, which DuckDB plans well when it inlines the CTE
	return false;
}

//! Whether equal values can hash to other buckets, as for NaNs and for zeros inside nested values
static bool EqualsValuesInOtherBuckets(const Value &value, bool nested) {
	if (value.IsNull()) {
		return false;
	}
	switch (value.type().InternalType()) {
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE: {
		auto number = value.GetValue<double>();
		return Value::IsNan(number) || (nested && number == 0);
	}
	case PhysicalType::STRUCT:
		for (auto &child : StructValue::GetChildren(value)) {
			if (EqualsValuesInOtherBuckets(child, true)) {
				return true;
			}
		}
		return false;
	case PhysicalType::LIST:
		for (auto &child : ListValue::GetChildren(value)) {
			if (EqualsValuesInOtherBuckets(child, true)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

//! Fold a single constant through the bucket() transform, returning the resulting partition_value
//! string ("6", "3", ...) that matches what the writer stores. Returns empty optional on any failure
//! (cast error, evaluation error, NULL) so the caller can skip this filter and fall back to zone maps.
static optional_idx FoldBucketValue(ClientContext &context, const Value &constant, const LogicalType &col_type,
                                    idx_t bucket_count, string &out_partition_value) {
	if (constant.IsNull()) {
		return optional_idx();
	}
	auto cast = constant.DefaultTryCastAs(col_type);
	if (!cast || EqualsValuesInOtherBuckets(*cast, false)) {
		return optional_idx();
	}
	auto const_expr = make_uniq<BoundConstantExpression>(std::move(*cast));
	auto bucket_expr = DuckLakePartitionUtils::ApplyBucketTransform(context, std::move(const_expr), bucket_count);
	Value result;
	if (!ExpressionExecutor::TryEvaluateScalar(context, *bucket_expr, result)) {
		// LCOV_EXCL_START
		return optional_idx();
		// LCOV_EXCL_STOP
	}
	if (result.IsNull()) {
		// LCOV_EXCL_START
		return optional_idx();
		// LCOV_EXCL_STOP
	}
	out_partition_value = result.ToString();
	return optional_idx(1);
}

//! Appends the partition values that hold a constant, false when they are not known
using partition_value_converter_t = std::function<bool(const Value &constant, vector<string> &partition_values)>;

//! Walk a bound filter expression and, for each convertible equality / IN-list constant, append the
//! resulting partition_value strings to `out`. Returns true if at least one valid constant was collected.
//! Unsupported shapes (range comparisons, OR-conjunctions, dynamic filters, etc.) return false
//! and pruning is skipped for this column — the existing zone-map path handles correctness.
static bool CollectEqualityPartitionValues(const Expression &expr, const partition_value_converter_t &convert,
                                           vector<string> &out) {
	// col = constant
	if (BoundComparisonExpression::IsComparison(expr)) {
		ExpressionType comparison_type;
		auto constant_expr =
		    ExpressionFilter::TryGetColumnConstantComparison(expr.Cast<BoundFunctionExpression>(), comparison_type);
		if (!constant_expr || comparison_type != ExpressionType::COMPARE_EQUAL) {
			return false;
		}
		return convert(constant_expr->GetValue(), out);
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR: {
		// col IN (C1, C2, ...)
		if (expr.GetExpressionType() != ExpressionType::COMPARE_IN) {
			return false;
		}
		auto &op_expr = expr.Cast<BoundOperatorExpression>();
		if (op_expr.GetChildren().size() < 2 || !ExpressionFilter::IsSimpleFilterColumnRef(*op_expr.GetChildren()[0])) {
			return false;
		}
		// an element that is not a constant can match in any partition, a NULL constant matches no row
		vector<string> partition_values;
		for (idx_t i = 1; i < op_expr.GetChildren().size(); i++) {
			auto &child = *op_expr.GetChildren()[i];
			if (child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
			auto &constant = child.Cast<BoundConstantExpression>().GetValue();
			if (constant.IsNull()) {
				continue;
			}
			if (!convert(constant, partition_values)) {
				return false;
			}
		}
		if (partition_values.empty()) {
			return false;
		}
		out.insert(out.end(), partition_values.begin(), partition_values.end());
		return true;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		// Only AND conjunctions give a valid (tighter) prune. A child equality on this column suffices;
		// over-inclusion from contradictory ANDs (a = 1 AND a = 2) is correctness-safe — the residual filter
		// still runs. OR-conjunctions could miss matching partitions, so they are left to the zone-map path.
		if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
			return false;
		}
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		for (auto &child : conjunction.GetChildren()) {
			CollectEqualityPartitionValues(*child, convert, out);
		}
		return !out.empty();
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto optional_child = ExpressionFilter::GetOptionalFilterChild(expr);
		return optional_child && CollectEqualityPartitionValues(*optional_child, convert, out);
	}
	default:
		return false;
	}
}

string DuckLakeMetadataManager::BuildBucketPartitionPruningClause(DuckLakeTableEntry &table,
                                                                  const FilterPushdownInfo &filter_info,
                                                                  const string &partition_value_table) {
	auto partition_data = table.GetPartitionData();
	// a transaction-local spec has no committed files written with it, so there is nothing to prune
	if (!partition_data || DuckLakeTransaction::IsTransactionLocal(partition_data->partition_id)) {
		return string();
	}
	// folding the constants does not depend on the settings of the connection, so the metadata connection is used
	auto &context = *transaction.GetConnection().context;
	auto table_id = table.GetTableId();
	string result;

	for (auto &field : partition_data->fields) {
		if (field.transform.type != DuckLakeTransformType::BUCKET) {
			continue;
		}
		auto it = filter_info.column_filters.find(field.field_id.index);
		if (it == filter_info.column_filters.end()) {
			continue;
		}
		const auto &col_filter = it->second;
		if (!col_filter.table_filter || !col_filter.table_filter->expr) {
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}

		auto fold_bucket = [&](const Value &constant, vector<string> &partition_values) {
			string partition_value;
			if (!FoldBucketValue(context, constant, col_filter.column_type, field.transform.bucket_count,
			                     partition_value)
			         .IsValid()) {
				return false;
			}
			partition_values.push_back(std::move(partition_value));
			return true;
		};
		vector<string> bucket_values;
		if (!CollectEqualityPartitionValues(*col_filter.table_filter->expr, fold_bucket, bucket_values)) {
			continue;
		}
		if (bucket_values.empty()) {
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}

		auto in_list = StringUtil::Join(bucket_values, bucket_values.size(), ", ", SQLString::ToString);
		string clause =
		    StringUtil::Format("data.data_file_id IN (SELECT data_file_id FROM %s "
		                       "WHERE table_id = %d AND partition_key_index = %d AND partition_value IN (%s))",
		                       partition_value_table, table_id.index, field.partition_key_index, in_list);

		if (!result.empty()) {
			result += " AND ";
		}
		result += clause;
	}
	if (result.empty()) {
		return result;
	}
	// partition values are only comparable for files written with the current partition spec
	return StringUtil::Format("(data.partition_id IS DISTINCT FROM %d OR (%s))", partition_data->partition_id, result);
}

//! The condition of a partition value that is not spelled as DuckLake spells the values of the type. Older versions
//! stored the text in the path of an imported file. Empty for a type whose partition values are not compared.
static string PathTextCondition(const LogicalType &type) {
	if (type.id() == LogicalTypeId::VARCHAR && !type.IsJSONType() && StringType::GetCollation(type).empty()) {
		// a path encodes special characters
		return "STRPOS(partition_value, '%') > 0";
	}
	if (type.id() == LogicalTypeId::DATE) {
		// DuckLake spells the year 0000 of a path as 0001 (BC)
		return "partition_value NOT SIMILAR TO '[1-9][0-9]{3}-[0-9]{2}-[0-9]{2}'";
	}
	if (type.id() == LogicalTypeId::UUID) {
		return "partition_value NOT SIMILAR TO '[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}'";
	}
	if (type.IsIntegral() && GetTypeIdSize(type.InternalType()) <= sizeof(int64_t)) {
		return "partition_value NOT SIMILAR TO '0|-?[1-9][0-9]*'";
	}
	return string();
}

//! Split the filter of a column into its conditions, which all have to hold
static void CollectColumnConditions(const Expression &expr, vector<reference<const Expression>> &conditions) {
	auto optional_child = ExpressionFilter::GetOptionalFilterChild(expr);
	if (optional_child) {
		CollectColumnConditions(*optional_child, conditions);
	} else if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			CollectColumnConditions(*child, conditions);
		}
	} else {
		conditions.push_back(expr);
	}
}

//! DuckDB turns a list of consecutive integers into a range, so a range with few values is a list as well.
//! Empty for any other filter, which can accept a NULL.
static vector<Value> ShortRangeValues(const vector<reference<const Expression>> &conditions, const LogicalType &type) {
	static constexpr idx_t MAX_VALUES = 1000;
	vector<Value> values;
	if (!type.IsIntegral()) {
		return values;
	}
	optional_ptr<const BoundConstantExpression> lower;
	optional_ptr<const BoundConstantExpression> upper;
	for (const Expression &condition : conditions) {
		if (!BoundComparisonExpression::IsComparison(condition)) {
			continue;
		}
		ExpressionType comparison_type;
		auto constant = ExpressionFilter::TryGetColumnConstantComparison(condition.Cast<BoundFunctionExpression>(),
		                                                                 comparison_type);
		if (constant && ConstantFilterCombiner::IsLowerBound(comparison_type)) {
			lower = constant;
		} else if (constant && ConstantFilterCombiner::IsUpperBound(comparison_type)) {
			upper = constant;
		}
	}
	if (!lower || !upper) {
		return values;
	}
	auto last = IntegralValue::Get(upper->GetValue());
	auto value = IntegralValue::Get(lower->GetValue());
	if (last - value >= hugeint_t(MAX_VALUES)) {
		return values;
	}
	for (; value <= last; value += 1) {
		values.push_back(Value::Numeric(type, value));
	}
	return values;
}

//! Append the partition values of the files that can pass the filter on an identity partition column, false when the
//! filter does not limit them to a list. is_settled tells that the statistics of the column rule out no more files, as
//! a file has only one value of it.
static bool CollectIdentityPartitionValues(const ColumnFilterInfo &column_filter, vector<string> &partition_values,
                                           bool &is_settled) {
	auto &type = column_filter.column_type;
	vector<reference<const Expression>> conditions;
	CollectColumnConditions(*column_filter.table_filter->expr, conditions);
	// the condition that lists the values, so they all pass it
	optional_ptr<const Expression> list;
	auto convert = [&](const Value &constant, vector<string> &values) {
		auto cast = constant.DefaultTryCastAs(type);
		if (!cast || cast->IsNull()) {
			return false;
		}
		auto value = cast->ToString();
		if (value.find('\0') != string::npos) {
			// not every catalog can compare a NUL byte
			return false;
		}
		auto stats = BaseStatistics::FromConstant(*cast);
		for (const Expression &condition : conditions) {
			if (&condition == list.get()) {
				continue;
			}
			auto result = ExpressionFilter::CheckExpressionStatistics(condition, stats);
			if (result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			    result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
				return true;
			}
			// the statistics are checked with a client context, so they decide more functions than the value does here,
			// but no more of DuckDB's own filter functions, such as the bloom filter of a join
			if (result != FilterPropagateResult::FILTER_ALWAYS_TRUE &&
			    !ExpressionFilter::ContainsInternalTableFilterFunction(condition)) {
				is_settled = false;
			}
		}
		if (type.IsIntegral() && (value == "0" || value == "1")) {
			// a column that was a BOOLEAN keeps the partition values of its older files
			values.push_back(value == "1" ? "true" : "false");
		} else if (type.id() == LogicalTypeId::DATE) {
			// iceberg_to_ducklake stored the number of days since 1970 before DuckDB 1.5
			values.push_back(to_string(DateValue::Get(*cast).days));
		} else if (type.id() == LogicalTypeId::UUID) {
			// and the bytes of a UUID
			values.push_back(cast->DefaultCastAs(LogicalType::BLOB).ToString());
		}
		values.push_back(std::move(value));
		return true;
	};
	for (const Expression &condition : conditions) {
		is_settled = true;
		list = condition;
		if (CollectEqualityPartitionValues(*list, convert, partition_values) && !partition_values.empty()) {
			return true;
		}
	}
	is_settled = true;
	list = nullptr;
	for (auto &value : ShortRangeValues(conditions, type)) {
		convert(value, partition_values);
	}
	return !partition_values.empty();
}

//! Erase the columns that a filter tree reads
static void EraseFilterColumns(const DuckLakeFilterNode &node, set<idx_t> &columns) {
	if (node.column_filter) {
		columns.erase(node.column_filter->column_field_index);
	}
	for (auto &child : node.children) {
		EraseFilterColumns(*child, columns);
	}
}

//! Whether a key is one of several keys of a column or lies between them. Older versions stored all values of an
//! imported file for such a column under its last key, and a compaction numbers the values of a file in the order of
//! their keys.
static bool CanHoldValuesOfOtherKeys(const vector<DuckLakePartitionField> &fields, idx_t key) {
	for (idx_t first = 0; first <= key; first++) {
		for (idx_t last = MaxValue<idx_t>(key, first + 1); last < fields.size(); last++) {
			if (fields[first].field_id == fields[last].field_id) {
				return true;
			}
		}
	}
	return false;
}

//! When the snapshot has fewer file ids, listing all files takes no longer than finding the files of a partition
static constexpr idx_t MIN_FILES_FOR_PARTITION_LOOKUP = 50000;

PartitionFiles DuckLakeMetadataManager::FindPartitionFiles(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                                           const FilterPushdownInfo &filter_info,
                                                           const string &metadata_table_prefix) {
	PartitionFiles files;
	auto partition_data = table.GetPartitionData();
	// a transaction-local spec has no committed files written with it, so there is nothing to find
	if (!partition_data || DuckLakeTransaction::IsTransactionLocal(partition_data->partition_id) ||
	    snapshot.next_file_id < MIN_FILES_FOR_PARTITION_LOOKUP) {
		return files;
	}
	auto &fields = partition_data->fields;
	vector<PartitionKeyFilter> keys;
	set<idx_t> settled_columns;
	for (idx_t field_idx = 0; field_idx < fields.size(); field_idx++) {
		auto &field = fields[field_idx];
		auto entry = filter_info.column_filters.find(field.field_id.index);
		if (field.transform.type != DuckLakeTransformType::IDENTITY || entry == filter_info.column_filters.end()) {
			continue;
		}
		auto &column_filter = entry->second;
		auto path_text = PathTextCondition(column_filter.column_type);
		if (path_text.empty() || CanHoldValuesOfOtherKeys(fields, field_idx)) {
			continue;
		}
		vector<string> partition_values;
		bool is_settled = false;
		if (!CollectIdentityPartitionValues(column_filter, partition_values, is_settled)) {
			continue;
		}
		keys.push_back({field.partition_key_index, std::move(partition_values), path_text});
		if (is_settled) {
			settled_columns.insert(entry->first);
		}
	}
	if (!keys.empty() && SelectPartitionFiles(table.GetTableId(), partition_data->partition_id, keys, snapshot,
	                                          metadata_table_prefix, files)) {
		files.settled_columns = std::move(settled_columns);
	}
	return files;
}

string DuckLakeMetadataManager::FileIdList(const set<idx_t> &file_ids) {
	return GenerateIDList(file_ids);
}

bool DuckLakeMetadataManager::SelectPartitionFiles(TableIndex table_id, idx_t partition_id,
                                                   const vector<PartitionKeyFilter> &keys, DuckLakeSnapshot,
                                                   const string &metadata_table_prefix, PartitionFiles &files) {
	// DuckDB compares a row with every value of a list inside an OR, a subquery looks it up in a hash table
	static constexpr idx_t MAX_COMPARED_VALUES = 100;
	// a server can compare text under another default collation
	auto partition_value = DuckLakeUtil::WithBinaryCollation("partition_value");
	// only a table with imported files has a name mapping
	auto has_imports = StringUtil::Format("EXISTS (SELECT 1 FROM %s.ducklake_column_mapping WHERE table_id = %d)",
	                                      metadata_table_prefix, table_id.index);
	string key_filter;
	string path_text;
	for (auto &key : keys) {
		auto values = StringUtil::Join(key.partition_values, key.partition_values.size(), ", ", SQLString::ToString);
		if (key.partition_values.size() > MAX_COMPARED_VALUES) {
			values = "SELECT UNNEST([" + values + "])";
		}
		key_filter += StringUtil::Format("%s(partition_key_index = %d AND (%s IN (%s) OR (%s AND %s)))",
		                                 key_filter.empty() ? "" : " OR ", key.partition_key_index, partition_value,
		                                 values, key.path_text, has_imports);
		path_text += StringUtil::Format(" WHEN %d THEN %s", key.partition_key_index, key.path_text);
	}
	// partition values are only comparable for files written with the current partition spec
	files.cte = StringUtil::Format(
	    R"(partition_files AS (
  SELECT data_file_id, TRUE AS check_stats
  FROM %s.ducklake_data_file
  WHERE table_id = %d AND partition_id IS DISTINCT FROM %d
  UNION ALL
  SELECT data_file_id, BOOL_OR(CASE partition_key_index%s END)
  FROM %s.ducklake_file_partition_value
  WHERE table_id = %d AND (%s)
  GROUP BY data_file_id
  HAVING COUNT(*) >= %d
))",
	    metadata_table_prefix, table_id.index, partition_id, path_text, metadata_table_prefix, table_id.index,
	    key_filter, keys.size());
	files.file_ids = "SELECT data_file_id FROM partition_files";
	files.unsettled_file_ids = "SELECT data_file_id FROM partition_files WHERE check_stats";
	return true;
}

//! Every statistics CTE adds a join to the file list query, whose planning grows fast with their number
static constexpr idx_t MAX_STATS_CTES = 32;

static string FileSizeFilter(const string &column, optional_idx min_size, optional_idx max_size) {
	string filter;
	if (min_size.IsValid()) {
		filter += StringUtil::Format(" AND %s >= %llu", column, min_size.GetIndex());
	}
	if (max_size.IsValid()) {
		filter += StringUtil::Format(" AND %s < %llu", column, max_size.GetIndex());
	}
	return filter;
}

string DuckLakeMetadataManager::OrderTermExpression(const DuckLakeFileListOrder &order) {
	auto cte_name = StatsCteName(order.column_field_index);
	return CastStatsToTarget(StatsColumn(cte_name, order.use_max ? "max_value" : "min_value"), order.column_type);
}

bool DuckLakeMetadataManager::OrdersByStats(const vector<DuckLakeFileListOrder> &file_order) {
	for (const auto &order : file_order) {
		if (!OrderTermExpression(order).empty()) {
			return true;
		}
	}
	return false;
}

//! The joins with the file events and with the files of a partition do not keep the id order the readers expect
static void RestoreFileIdOrder(vector<DuckLakeFileListEntry> &files) {
	auto by_id = [](const DuckLakeFileListEntry &a, const DuckLakeFileListEntry &b) {
		return a.file_id.index < b.file_id.index;
	};
	if (std::is_sorted(files.begin(), files.end(), by_id)) {
		return;
	}
	// sort the positions so that every entry moves once
	vector<idx_t> positions(files.size());
	std::iota(positions.begin(), positions.end(), idx_t(0));
	std::stable_sort(positions.begin(), positions.end(), [&](idx_t a, idx_t b) { return by_id(files[a], files[b]); });
	vector<DuckLakeFileListEntry> ordered;
	ordered.reserve(files.size());
	for (auto position : positions) {
		ordered.push_back(std::move(files[position]));
	}
	files = std::move(ordered);
}

string DuckLakeMetadataManager::GenerateFileListQuery(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                                      const FilterPushdownInfo *filter_info,
                                                      const vector<DuckLakeFileListOrder> &file_order,
                                                      vector<idx_t> &runtime_filter_stats_columns,
                                                      FileListType file_list_type,
                                                      const string &metadata_table_prefix) {
	D_ASSERT(file_list_type == FileListType::SCAN || file_order.empty());
	D_ASSERT(file_list_type == FileListType::SCAN || runtime_filter_stats_columns.empty());
	FilterSQLResult filter_result;
	PartitionFiles partition_files;
	unique_ptr<FilterPushdownInfo> unsettled_filters;
	if (filter_info && !filter_info->Empty()) {
		partition_files = FindPartitionFiles(table, snapshot, *filter_info, metadata_table_prefix);
		if (partition_files.unsettled_file_ids.empty() && !partition_files.settled_columns.empty()) {
			// these filters hold for every file of the list
			unsettled_filters = filter_info->Copy();
			for (auto &column_field_index : partition_files.settled_columns) {
				unsettled_filters->column_filters.erase(column_field_index);
			}
			filter_info = unsettled_filters.get();
		}
		// statistics that serve more than the filter of their column are read for every file of the list
		for (auto &tree : filter_info->filter_trees) {
			EraseFilterColumns(*tree.root, partition_files.settled_columns);
		}
		filter_result = ConvertFilterPushdownToSQL(*filter_info);
		if (table.GetPartitionData()) {
			auto partition_value_table = metadata_table_prefix + ".ducklake_file_partition_value";
			auto bucket_clause = BuildBucketPartitionPruningClause(table, *filter_info, partition_value_table);
			if (!bucket_clause.empty()) {
				if (!filter_result.where_conditions.empty()) {
					filter_result.where_conditions += " AND ";
				}
				filter_result.where_conditions += bucket_clause;
			}
		}
	}
	auto table_id = table.GetTableId();
	auto file_events = WritesFileVisibilityEvents();
	auto &catalog = transaction.GetCatalog();
	auto &chain = catalog.AttachedChain();

	const unordered_set<string> runtime_stats {"min_value", "max_value", "contains_nan"};
	for (auto &column_field_index : runtime_filter_stats_columns) {
		AddCTERequirement(filter_result.required_ctes, column_field_index, runtime_stats);
		partition_files.settled_columns.erase(column_field_index);
	}
	if (filter_info && file_list_type == FileListType::SCAN) {
		// a filter the conditions do not express is checked against the file statistics, within the budget
		const auto max_ctes = MinValue<idx_t>(MAX_STATS_CTES, MaxColumnCount() / 4);
		for (auto &column_field_index : filter_result.unexpressed_columns) {
			if (runtime_filter_stats_columns.size() >= max_ctes) {
				break;
			}
			auto &column_filter = filter_info->column_filters.at(column_field_index);
			if (!DuckLakeColumnStats::StatsFromBounds(column_filter.column_type) ||
			    !DuckLakeColumnStats::BoundsAreTrusted(column_filter.column_type) ||
			    std::find(runtime_filter_stats_columns.begin(), runtime_filter_stats_columns.end(),
			              column_field_index) != runtime_filter_stats_columns.end()) {
				continue;
			}
			if (filter_result.required_ctes.count(column_field_index) == 0 &&
			    filter_result.required_ctes.size() >= max_ctes) {
				continue;
			}
			runtime_filter_stats_columns.push_back(column_field_index);
			AddCTERequirement(filter_result.required_ctes, column_field_index, runtime_stats);
		}
	}
	for (auto &order : file_order) {
		auto entry =
		    filter_result.required_ctes.emplace(order.column_field_index, CTERequirement(order.column_field_index, {}))
		        .first;
		entry->second.referenced_stats.insert(order.use_max ? "max_value" : "min_value");
		partition_files.settled_columns.erase(order.column_field_index);
	}
	auto data_files =
	    DataFileSource(file_events, chain, metadata_table_prefix, table_id.index, partition_files.file_ids);
	auto live_condition = StringUtil::Format("table_id=%d  AND {SNAPSHOT_ID} >= begin_snapshot\n"
	                                         "          AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL)",
	                                         table_id.index);
	string live_files;
	const bool has_lookups =
	    std::any_of(filter_result.required_ctes.begin(), filter_result.required_ctes.end(),
	                [](const pair<const idx_t, CTERequirement> &entry) { return !entry.second.lookups.lists.empty(); });
	if (has_lookups) {
		live_files = StringUtil::Format("  SELECT *\n  FROM %s\n  WHERE %s\n", data_files, live_condition);
		data_files = "live_files";
	}
	string query = GenerateCTESectionFromRequirements(filter_result.required_ctes, table_id, metadata_table_prefix,
	                                                  partition_files, live_files);
	// one join per column serves both the filter conditions and the runtime stats below
	string stats_join_list = GenerateStatsJoinList(filter_result.required_ctes);

	string stats_select_list;
	string order_by_clause;
	for (auto &column_field_index : runtime_filter_stats_columns) {
		auto cte_name = StatsCteName(column_field_index);
		stats_select_list += StringUtil::Format(
		    ", %s AS %s_min_value, %s AS %s_max_value, %s AS %s_contains_nan", StatsColumn(cte_name, "min_value"),
		    cte_name, StatsColumn(cte_name, "max_value"), cte_name, StatsColumn(cte_name, "contains_nan"), cte_name);
	}

	// the order of the files, e.g. the files with the highest values of a top-N come first, so that the bound of the
	// top-N prunes the other files early
	vector<string> order_terms;
	for (const auto &order : file_order) {
		auto cast_expr = OrderTermExpression(order);
		if (!cast_expr.empty()) {
			order_terms.push_back(cast_expr + (order.descending ? " DESC" : " ASC") + " NULLS LAST");
		}
	}
	if (!order_terms.empty()) {
		order_by_clause = "\nORDER BY " + StringUtil::Join(order_terms, ", ");
	}

	string select_list;
	if (file_list_type == FileListType::EXTENDED) {
		select_list = "data.data_file_id, del.delete_file_id, data.record_count, " + GetDataFileSelectList("data") +
		              ", data.row_id_start, data.mapping_id, " + GetDeleteFileSelectList("del") +
		              ", del.begin_snapshot";
	} else {
		select_list = "data.data_file_id, " + GetDataFileSelectList("data") +
		              ", data.row_id_start, data.begin_snapshot, data.partial_max, data.mapping_id, " +
		              GetDeleteFileSelectList("del") + stats_select_list;
		if (catalog.OnBranch()) {
			// the segments of the add events give the caps of an inherited data file and of its delete file
			select_list += ", data.begin_segment, del.begin_segment, del.delete_file_id, del.begin_snapshot";
		}
	}

	// the live delete files of the table, on a branch one per data file
	auto delete_filter = live_condition + FileIdFilter("data_file_id", partition_files.file_ids);
	string delete_files;
	if (catalog.OnBranch()) {
		delete_files = ChosenDeleteFiles(
		    chain, DeleteFileSource(file_events, chain, metadata_table_prefix, table_id.index), delete_filter);
	} else {
		delete_files = StringUtil::Format("SELECT *\n    FROM %s%s\n    WHERE %s",
		                                  DeleteFileSource(file_events, metadata_table_prefix, table_id.index),
		                                  file_events ? " del_src" : "", delete_filter);
	}
	// Add base query
	query += StringUtil::Format(
	    R"(
SELECT %s
FROM %s data
%s
LEFT JOIN (
    %s
    ) del ON del.data_file_id = data.data_file_id
WHERE data.table_id=%d AND {SNAPSHOT_ID} >= data.begin_snapshot AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL)
		)",
	    select_list, data_files, stats_join_list, delete_files, table_id.index);

	if (!filter_result.where_conditions.empty()) {
		query += "\nAND " + filter_result.where_conditions;
	}
	return query + order_by_clause;
}

vector<DuckLakeFileListEntry>
DuckLakeMetadataManager::GetFilesForTable(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                          const FilterPushdownInfo *filter_info, bool include_local_changes,
                                          optional_ptr<const vector<DuckLakeProjectedColumn>> projection) {
	auto table_id = table.GetTableId();

	// Top-N dynamic filters order the files by their statistics and check them per file
	vector<DuckLakeFileListOrder> file_order;
	vector<idx_t> runtime_filter_stats_columns;
	if (filter_info) {
		for (auto &entry : filter_info->column_filters) {
			auto &col_filter = entry.second;
			auto dynamic_filter_data = ExpressionFilter::GetOptionalDynamicFilterData(*col_filter.table_filter);
			if (dynamic_filter_data) {
				ExpressionType comparison_type;
				{
					annotated_shared_lock<annotated_shared_mutex> l(dynamic_filter_data->lock);
					comparison_type = dynamic_filter_data->comparison_type;
				}
				// only one column orders the files: a top-N typically has a single ordering column, and several
				// columns would have conflicting requirements (e.g. ORDER BY a DESC, b ASC)
				const bool seeking_high_values = comparison_type == ExpressionType::COMPARE_GREATERTHAN ||
				                                 comparison_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO;
				const bool seeking_low_values = comparison_type == ExpressionType::COMPARE_LESSTHAN ||
				                                comparison_type == ExpressionType::COMPARE_LESSTHANOREQUALTO;
				if (file_order.empty() && (seeking_high_values || seeking_low_values)) {
					// the files with the highest maximum (or the lowest minimum) come first
					file_order.push_back({col_filter.column_field_index, seeking_high_values, seeking_high_values,
					                      col_filter.column_type});
				}
				runtime_filter_stats_columns.push_back(col_filter.column_field_index);
			}
		}
		for (auto &order : filter_info->file_order) {
			file_order.push_back(order);
		}
		for (auto column_field_index : filter_info->runtime_filter_columns) {
			if (std::find(runtime_filter_stats_columns.begin(), runtime_filter_stats_columns.end(),
			              column_field_index) == runtime_filter_stats_columns.end()) {
				runtime_filter_stats_columns.push_back(column_field_index);
			}
		}
	}

	auto &catalog = transaction.GetCatalog();
	auto &chain = catalog.AttachedChain();
	map<idx_t, set<idx_t>> inlined_deletions;
	map<idx_t, unordered_map<idx_t, idx_t>> inherited_deletions;
	map<idx_t, unordered_map<idx_t, idx_t>> own_deletions;
	if (catalog.OnBranch()) {
		// read before the files, a flush of an ancestor in between then leaves its deletions in both reads
		inlined_deletions =
		    ReadInlinedFileDeletions(table_id, snapshot, include_local_changes, &inherited_deletions, &own_deletions);
	}

	auto query = GenerateFileListQuery(table, snapshot, filter_info, file_order, runtime_filter_stats_columns);
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to get data file list from DuckLake: ");

	if (!catalog.OnBranch()) {
		// Query inlined file deletions for this table
		inlined_deletions = ReadInlinedFileDeletions(table_id, snapshot, include_local_changes);
	}

	vector<DuckLakeFileListEntry> files;
	for (auto &row : *result) {
		DuckLakeFileListEntry file_entry;
		idx_t col_idx = 0;
		file_entry.file_id = DataFileIndex(row.GetValue<idx_t>(col_idx++));
		file_entry.file = ReadDataFile(table, row, col_idx, IsEncrypted());
		file_entry.row_id_start = OptIdx(row, col_idx++);
		file_entry.snapshot_id = row.GetValue<idx_t>(col_idx++);
		auto partial_max = OptIdx(row, col_idx++);
		file_entry.mapping_id = ReadMappingId(row, col_idx);
		file_entry.delete_file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		for (auto &column_field_index : runtime_filter_stats_columns) {
			DuckLakeFileColumnStats column_stats;
			column_stats.has_min = TryReadValue(row, col_idx++, column_stats.min);
			column_stats.has_max = TryReadValue(row, col_idx++, column_stats.max);
			column_stats.has_contains_nan = TryReadValue(row, col_idx++, column_stats.contains_nan);
			file_entry.column_min_max.emplace(column_field_index, std::move(column_stats));
		}
		optional_idx begin_segment;
		if (catalog.OnBranch()) {
			begin_segment = row.GetValue<idx_t>(col_idx++);
			file_entry.snapshot_branch_id = chain.Segments()[begin_segment.GetIndex()].branch_id;
			auto delete_segment = OptIdx(row, col_idx++);
			if (delete_segment.IsValid()) {
				// an inherited delete file applies the deletes dated up to the cap of its writer's segment
				file_entry.delete_snapshot_filter_max = chain.SegmentCap(delete_segment.GetIndex());
				file_entry.delete_file_branch_id = chain.Segments()[delete_segment.GetIndex()].branch_id;
				file_entry.delete_file_id = DataFileIndex(row.GetValue<idx_t>(col_idx));
				file_entry.delete_file_begin_snapshot = row.GetValue<idx_t>(col_idx + 1);
			}
			col_idx += 2;
		}
		if (partial_max.IsValid()) {
			// the rows of an inherited partial file dated past the cap of its writer's segment stay invisible
			SetSnapshotFilter(chain.SnapshotBound(begin_segment, snapshot.snapshot_id), partial_max.GetIndex(),
			                  file_entry);
		}

		// Populate inlined file deletions for this file
		auto del_entry = inlined_deletions.find(file_entry.file_id.index);
		if (del_entry != inlined_deletions.end()) {
			file_entry.inlined_file_deletions = std::move(del_entry->second);
		}
		auto inherited_entry = inherited_deletions.find(file_entry.file_id.index);
		if (inherited_entry != inherited_deletions.end()) {
			file_entry.inherited_inlined_deletions = std::move(inherited_entry->second);
		}
		auto own_entry = own_deletions.find(file_entry.file_id.index);
		if (own_entry != own_deletions.end()) {
			file_entry.own_inlined_deletions = std::move(own_entry->second);
		}

		files.push_back(std::move(file_entry));
	}
	if (!OrdersByStats(file_order)) {
		RestoreFileIdOrder(files);
	}
	return files;
}

vector<DuckLakeFileListEntry>
DuckLakeMetadataManager::GetTableInsertions(DuckLakeTableEntry &table, DuckLakeSnapshot start_snapshot,
                                            DuckLakeSnapshot end_snapshot,
                                            optional_ptr<const vector<DuckLakeProjectedColumn>> projection,
                                            optional_ptr<const DuckLakeBranchChain> read_chain) {
	auto table_id = table.GetTableId();
	auto &chain = ReadChain(read_chain);
	bool on_branch = chain.OnBranch();
	string select_list = GetDataFileSelectList("data") +
	                     ", data.row_id_start, data.begin_snapshot, data.partial_max, data.mapping_id, " +
	                     GetDeleteFileSelectList("del");
	if (on_branch) {
		// the segment of the add event bounds the rows of an inherited partial file
		select_list += ", data.begin_segment";
	}
	// Files either match the exact snapshot range
	// Or they have partial_max set, which means they are a file with many snapshot ids, and might contain
	// the snapshot we need
	// Rows deleted in the snapshot that inserted them were never visible
	auto delete_filter = StringUtil::Format("table_id=%d AND begin_snapshot >= %d AND begin_snapshot <= {SNAPSHOT_ID}",
	                                        table_id.index, start_snapshot.snapshot_id);
	string delete_files;
	if (on_branch) {
		// the join matches the begins, so a branch chooses one delete file per data file and begin
		delete_files = ChosenDeleteFiles(chain, DeleteFiles(table_id, chain), delete_filter, true);
	} else {
		delete_files =
		    StringUtil::Format("SELECT *\n\tFROM %s\n\tWHERE %s", DeleteFiles(table_id, chain), delete_filter);
	}
	auto query = StringUtil::Format(R"(
SELECT %s
FROM %s data
LEFT JOIN (
	%s
) del ON del.data_file_id = data.data_file_id AND del.begin_snapshot = data.begin_snapshot AND data.partial_max IS NULL
WHERE data.table_id=%d AND data.begin_snapshot <= {SNAPSHOT_ID} AND (
	(data.begin_snapshot >= %d) OR
	(data.partial_max IS NOT NULL AND data.partial_max >= %d)
);
		)",
	                                select_list, DataFiles(table_id, chain), delete_files, table_id.index,
	                                start_snapshot.snapshot_id, start_snapshot.snapshot_id);

	auto result = Query(end_snapshot, query);
	result->ThrowIfError("Failed to get table insertion file list from DuckLake: ");
	auto rewrite_snapshots = GetTableRewriteSnapshots(table_id, start_snapshot, end_snapshot, read_chain);
	vector<DuckLakeFileListEntry> files;
	for (auto &row : *result) {
		DuckLakeFileListEntry file_entry;
		idx_t col_idx = 0;
		file_entry.file = ReadDataFile(table, row, col_idx, IsEncrypted());
		file_entry.row_id_start = OptIdx(row, col_idx++);
		auto begin_snapshot = row.GetValue<idx_t>(col_idx++);
		file_entry.snapshot_id = begin_snapshot;
		auto partial_max = OptIdx(row, col_idx++);
		file_entry.mapping_id = ReadMappingId(row, col_idx);
		file_entry.delete_file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		optional_idx begin_segment;
		if (on_branch) {
			begin_segment = row.GetValue<idx_t>(col_idx++);
		}
		if (partial_max.IsValid()) {
			// the rows of an inherited partial file dated past the cap of its writer's segment were never visible
			auto row_bound = chain.SnapshotBound(begin_segment, end_snapshot.snapshot_id);
			if (row_bound < start_snapshot.snapshot_id) {
				// no row of the file is dated in the range
				continue;
			}
			// Set upper bound filter if partial_max > row_bound
			SetSnapshotFilter(row_bound, partial_max.GetIndex(), file_entry);
			// Set lower bound filter if begin_snapshot < start_snapshot
			// This means the file contains rows from before start_snapshot that we need to filter out
			if (begin_snapshot < start_snapshot.snapshot_id) {
				file_entry.snapshot_filter_min = start_snapshot.snapshot_id;
			}
			for (auto snapshot_id : rewrite_snapshots) {
				if (snapshot_id >= begin_snapshot && snapshot_id <= partial_max.GetIndex()) {
					file_entry.snapshot_filter_excluded.push_back(snapshot_id);
				}
			}
		} else if (rewrite_snapshots.count(begin_snapshot)) {
			// the rows of a file written by a rewrite were inserted before
			continue;
		}
		files.push_back(std::move(file_entry));
	}
	return files;
}

void DuckLakeMetadataManager::SetPreviousDeleteFiles(vector<DuckLakeDeleteScanEntry> &files) {
	// the delete files by their data file and their begin
	multimap<pair<idx_t, idx_t>, reference<DuckLakeDeleteScanEntry>> delete_files;
	for (auto &entry : files) {
		if (entry.dated_by_earlier_files && !entry.delete_file.path.empty()) {
			delete_files.emplace(make_pair(entry.file_id.index, entry.snapshot_id.GetIndex()), entry);
		}
	}
	optional_ptr<DuckLakeDeleteScanEntry> previous;
	for (auto &delete_file : delete_files) {
		auto &entry = delete_file.second.get();
		if (previous && previous->file_id == entry.file_id) {
			entry.previous_delete_file = previous->delete_file;
		}
		previous = entry;
	}
}

vector<DuckLakeDeleteScanEntry>
DuckLakeMetadataManager::GetTableDeletions(DuckLakeTableEntry &table, DuckLakeSnapshot start_snapshot,
                                           DuckLakeSnapshot end_snapshot, bool include_local_changes,
                                           optional_ptr<const vector<DuckLakeProjectedColumn>> projection,
                                           optional_ptr<const DuckLakeBranchChain> read_chain) {
	auto table_id = table.GetTableId();
	auto &catalog = transaction.GetCatalog();
	auto &chain = ReadChain(read_chain);
	bool on_branch = chain.OnBranch();
	string insert_snapshot = "CASE WHEN data.partial_max IS NULL THEN data.begin_snapshot END";
	string select_list = "data.data_file_id, " + GetDataFileSelectList("data") +
	                     ", data.row_id_start, data.record_count, data.mapping_id, " + insert_snapshot + ", " +
	                     GetDeleteFileSelectList("current_delete") + ", " + GetDeleteFileSelectList("previous_delete");
	// the segments of the add events bound the dated deletes and the rows of inherited files
	string segment_column = on_branch ? ", begin_segment" : "";
	// on an equal back dated begin the file of the later segment is the later one
	string segment_order = on_branch ? ", begin_segment DESC" : "";
	// the id breaks the tie of an equal segment and begin, as the choice of the current file does
	string delete_id_order = on_branch ? ", delete_file_id DESC" : "";
	string delete_file_segments = on_branch ? ", current_delete.begin_segment, previous_delete.begin_segment, "
	                                          "data.begin_segment, current_delete.partial_max"
	                                        : "";
	string file_delete_segments = on_branch ? ", CAST(NULL AS BIGINT), previous_delete.begin_segment, "
	                                          "data.begin_segment, CAST(NULL AS BIGINT)"
	                                        : "";
	string inlined_segments = on_branch ? ", CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), data.begin_segment, "
	                                      "CAST(NULL AS BIGINT)"
	                                    : "";

	// Check if we have an inlined deletion table for this table (usually cached, no DB hit)
	auto inlined_table_name = GetInlinedDeletionTableName(table_id, end_snapshot, include_local_changes, read_chain);
	bool has_inlined_table = !inlined_table_name.empty();

	// a rewrite ends data files without deleting their rows
	string rewrite_end_filter;
	string rewrite_end_condition;
	auto rewrite_snapshots = GetTableRewriteSnapshots(table_id, start_snapshot, end_snapshot, read_chain);
	if (!rewrite_snapshots.empty()) {
		auto snapshot_list = GenerateIDList(rewrite_snapshots);
		rewrite_end_filter = StringUtil::Format(" AND end_snapshot NOT IN (%s)", snapshot_list);
		rewrite_end_condition = StringUtil::Format(" OR data.end_snapshot IN (%s)", snapshot_list);
	}

	// Build the query with optional CTE for inlined deletions
	// Deletes come in three flavors:
	// 1. Deletes stored in the ducklake_delete_file table (partial deletes)
	// 2. Data files being deleted entirely through setting end_snapshot (full file deletes)
	// 3. Inlined file deletions stored in the metadata database
	// For all deletes, we need to obtain any PREVIOUS deletes as well to exclude rows already deleted
	string query;

	// Add CTE for aggregated inlined deletions if the table exists
	if (has_inlined_table) {
		query = StringUtil::Format(R"(
WITH inlined_dels AS (
	SELECT file_id,
	       LIST(STRUCT_PACK(row_id := row_id, snapshot_id := begin_snapshot)) as deletions,
	       MIN(begin_snapshot) as min_snapshot
	FROM {METADATA_CATALOG}.%s
	WHERE begin_snapshot >= %d AND %s
	GROUP BY file_id
),
main_results AS (
)",
		                           inlined_table_name, start_snapshot.snapshot_id,
		                           InlinedDeletionView(catalog.SupportsRowVisibility(), chain, "", "{SNAPSHOT_ID}"));
	} else {
		query = "WITH main_results AS (\n";
	}

	// the delete files the range can read, on a branch one per data file
	auto current_filter = StringUtil::Format("table_id = %d AND begin_snapshot <= {SNAPSHOT_ID}", table_id.index);
	string current_delete_files;
	if (on_branch) {
		current_delete_files =
		    StringUtil::Format("(%s) chosen", ChosenDeleteFiles(chain, DeleteFiles(table_id, chain), current_filter));
	} else {
		current_delete_files = StringUtil::Format("{DELETE_FILES}\n\tWHERE %s", current_filter);
	}

	// the delete files that can hold deletes of the range, including flushes and files with inlined deletes
	auto delete_file_in_range = StringUtil::Format(
	    "current_delete.begin_snapshot >= %d OR current_delete.partial_max >= %d OR (current_delete.partial_max IS "
	    "NULL AND data.partial_max IS NOT NULL)%s",
	    start_snapshot.snapshot_id, start_snapshot.snapshot_id,
	    has_inlined_table ? " OR data.data_file_id IN (SELECT file_id FROM inlined_dels)" : "");

	// the latest delete file of each data file that began within the bound
	auto previous_delete = [&](const string &bound) {
		return StringUtil::Format(R"(LEFT JOIN LATERAL (
	SELECT DISTINCT ON (data_file_id)
		data_file_id,
		path,
		path_is_relative,
		file_size_bytes,
		footer_size,
		encryption_key,
		format%s{FILE_COUNTS}
	FROM {DELETE_FILES}
	WHERE table_id = %d AND begin_snapshot %s
	ORDER BY data_file_id ASC%s, begin_snapshot DESC%s
) AS previous_delete
USING (data_file_id))",
		                          segment_column, table_id.index, bound, segment_order, delete_id_order);
	};

	// Main query: partial deletes from delete_file table and full file deletes
	query +=
	    StringUtil::Format(R"(
SELECT %s, current_delete.begin_snapshot, false AS file_deleted%s FROM (
	SELECT data_file_id, begin_snapshot%s, path, path_is_relative, file_size_bytes, footer_size, encryption_key, format,
		partial_max{FILE_COUNTS}
	FROM %s
) AS current_delete
%s
JOIN (
	SELECT *
	FROM {DATA_FILES} data
	WHERE table_id = %d
) AS data
USING (data_file_id)
WHERE %s

UNION ALL

SELECT %s, data.end_snapshot, true%s FROM (
	SELECT *
	FROM {DATA_FILES}
	WHERE table_id = %d AND end_snapshot >= %d AND end_snapshot <= {SNAPSHOT_ID}%s
) AS data
%s, (
	SELECT CAST(NULL AS VARCHAR) AS path,
		CAST(NULL AS BOOLEAN) AS path_is_relative,
		CAST(NULL AS BIGINT) AS file_size_bytes,
		CAST(NULL AS BIGINT) AS footer_size,
		CAST(NULL AS VARCHAR) AS encryption_key,
		CAST(NULL AS VARCHAR) format{NULL_FILE_COUNTS}
) current_delete
)",
	                       select_list, delete_file_segments, segment_column, current_delete_files,
	                       previous_delete("< " + to_string(start_snapshot.snapshot_id)), table_id.index,
	                       delete_file_in_range, select_list, file_delete_segments, table_id.index,
	                       start_snapshot.snapshot_id, rewrite_end_filter, previous_delete("<= data.end_snapshot"));
	// the row group count only exists in the metadata of DuckLake 1.1
	string row_group_count =
	    transaction.GetCatalog().SupportsV1_1Metadata() ? "row_group_count" : "CAST(NULL AS BIGINT) AS row_group_count";
	query =
	    StringUtil::Replace(query, "{FILE_COUNTS}", read_file_counts ? ", delete_count, " + row_group_count : string());
	query = StringUtil::Replace(
	    query, "{NULL_FILE_COUNTS}",
	    read_file_counts ? ", CAST(NULL AS BIGINT) AS delete_count, CAST(NULL AS BIGINT) AS row_group_count" : "");

	if (has_inlined_table) {
		string null_file_cols = "CAST(NULL AS VARCHAR) AS path, CAST(NULL AS BOOLEAN) AS path_is_relative, CAST(NULL "
		                        "AS BIGINT) AS file_size_bytes, CAST(NULL AS BIGINT) AS footer_size";
		if (IsEncrypted()) {
			null_file_cols += ", CAST(NULL AS VARCHAR) AS encryption_key";
		}
		null_file_cols += ", NULL format";
		if (read_file_counts) {
			null_file_cols += ", CAST(NULL AS BIGINT) AS row_count, CAST(NULL AS BIGINT) AS row_group_count";
		}
		query += StringUtil::Format(R"(
UNION ALL

SELECT data.data_file_id, %s, data.row_id_start, data.record_count, data.mapping_id, %s,
       %s,
       %s,
       inlined_dels.min_snapshot, false%s
FROM {DATA_FILES} data
JOIN inlined_dels ON data.data_file_id = inlined_dels.file_id
WHERE data.table_id = %d
  AND data.data_file_id NOT IN (
      SELECT data_file_id FROM {DELETE_FILES}
      WHERE table_id = %d AND begin_snapshot <= {SNAPSHOT_ID}
  )
  AND (data.end_snapshot IS NULL OR data.end_snapshot < %d OR data.end_snapshot > {SNAPSHOT_ID}%s)
)",
		                            GetDataFileSelectList("data"), insert_snapshot, null_file_cols, null_file_cols,
		                            inlined_segments, table_id.index, table_id.index, start_snapshot.snapshot_id,
		                            rewrite_end_condition);
	}

	query = StringUtil::Replace(query, "{DATA_FILES}", DataFiles(table_id, chain));
	query = StringUtil::Replace(query, "{DELETE_FILES}", DeleteFiles(table_id, chain));

	// Close the main_results CTE and do the final SELECT with LEFT JOIN on inlined_dels
	if (has_inlined_table) {
		query += R"(
)
SELECT main_results.*, inlined_dels.deletions
FROM main_results
LEFT JOIN inlined_dels ON main_results.data_file_id = inlined_dels.file_id
)";
	} else {
		query += R"(
)
SELECT main_results.*, NULL as deletions
FROM main_results
)";
	}

	auto result = Query(end_snapshot, query);
	result->ThrowIfError("Failed to get table deletion file list from DuckLake: ");

	// a pick that starts on main can meet delete files an older release filled with the rows of those before them
	bool dates_copied_rows = read_chain && chain.OwnerOf(start_snapshot.snapshot_id) == 0;
	// Build entries from the unified query result
	vector<DuckLakeDeleteScanEntry> files;
	unordered_set<idx_t> files_with_inlined_deletions;
	vector<idx_t> copied_entries;
	for (auto &row : *result) {
		DuckLakeDeleteScanEntry entry;
		idx_t col_idx = 0;
		auto file_id = row.GetValue<idx_t>(col_idx++);
		entry.file_id = DataFileIndex(file_id);
		entry.file = ReadDataFile(table, row, col_idx, IsEncrypted());
		entry.row_id_start = OptIdx(row, col_idx++);
		entry.row_count = row.GetValue<idx_t>(col_idx++);
		entry.mapping_id = ReadMappingId(row, col_idx);
		entry.insert_snapshot = OptIdx(row, col_idx++);
		entry.delete_file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		entry.previous_delete_file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		entry.snapshot_id = row.GetValue<idx_t>(col_idx++);
		entry.file_deleted = row.GetValue<bool>(col_idx++);
		// store the snapshot range for filtering embedded snapshot IDs
		entry.start_snapshot = start_snapshot.snapshot_id;
		entry.end_snapshot = end_snapshot.snapshot_id;
		entry.dated_by_earlier_files = dates_copied_rows && entry.snapshot_id.GetIndex() >= start_snapshot.snapshot_id;
		if (on_branch) {
			// the embedded ids of an inherited file apply up to the cap of the segment that wrote it
			auto current_segment = OptIdx(row, col_idx++);
			auto previous_segment = OptIdx(row, col_idx++);
			auto data_segment = OptIdx(row, col_idx++);
			auto partial_max = OptIdx(row, col_idx++);
			entry.end_snapshot = chain.SnapshotBound(current_segment, end_snapshot.snapshot_id);
			if (previous_segment.IsValid()) {
				entry.previous_delete_snapshot_max = chain.SegmentCap(previous_segment.GetIndex());
				if (entry.dated_by_earlier_files && !entry.file_deleted) {
					// the file before a listed delete file takes out only the rows it dates ahead of the range
					entry.previous_delete_snapshot_max =
					    chain.SnapshotBound(previous_segment, start_snapshot.snapshot_id - 1);
				}
			}
			if (!entry.insert_snapshot.IsValid() && data_segment.IsValid() &&
			    chain.SegmentCap(data_segment.GetIndex()).IsValid()) {
				entry.row_snapshot_max = chain.SnapshotBound(data_segment, end_snapshot.snapshot_id);
			}
			// a chosen file that begins in the range can hold copied rows, which the earlier files of the view date
			if (!entry.delete_file.path.empty() && (dates_copied_rows || !partial_max.IsValid()) &&
			    entry.snapshot_id.GetIndex() > start_snapshot.snapshot_id) {
				copied_entries.push_back(files.size());
			}
		}

		// Parse inlined file deletions from the LIST column (last column)
		// a data file has an entry for each delete file, only one scans its inlined deletions
		if (!row.IsNull(col_idx) && (entry.file_deleted || files_with_inlined_deletions.insert(file_id).second)) {
			auto deletions_list = row.GetValue<Value>(col_idx);
			auto &list_children = ListValue::GetChildren(deletions_list);
			for (auto &child : list_children) {
				auto &struct_children = StructValue::GetChildren(child);
				auto row_id = struct_children[0].GetValue<idx_t>();
				auto snapshot_id = struct_children[1].GetValue<idx_t>();
				entry.inlined_file_deletions[row_id] = snapshot_id;
			}
		}

		files.push_back(std::move(entry));
	}
	if (!copied_entries.empty()) {
		ReadEarlierDeleteFiles(table, end_snapshot, files, copied_entries, chain);
	}
	if (!has_inlined_table) {
		return files;
	}
	// the inlined deletions of a deleted data file are scanned with its file delete only
	unordered_map<idx_t, reference<DuckLakeDeleteScanEntry>> deleted_files;
	for (auto &entry : files) {
		if (entry.file_deleted) {
			deleted_files.emplace(entry.file_id.index, entry);
		}
	}
	if (deleted_files.empty()) {
		return files;
	}
	for (auto &entry : files) {
		if (!entry.file_deleted && deleted_files.count(entry.file_id.index)) {
			entry.inlined_file_deletions.clear();
		}
	}
	// the rows of earlier inlined deletions are not part of the file delete
	vector<DataFileIndex> deleted_file_ids;
	for (auto &entry : deleted_files) {
		deleted_file_ids.emplace_back(entry.first);
	}
	// on 2.0 only the deletion rows of the lineage apply
	string lineage_filter;
	if (transaction.GetCatalog().SupportsRowVisibility()) {
		lineage_filter = InlinedDeletionView(true, chain, "", "{SNAPSHOT_ID}") + " AND ";
	}
	auto earlier_deletions =
	    Query(end_snapshot, StringUtil::Format(R"(
SELECT file_id, row_id, begin_snapshot
FROM {METADATA_CATALOG}.%s
WHERE %sbegin_snapshot < %d AND file_id IN (%s)
)",
	                                           inlined_table_name, lineage_filter, start_snapshot.snapshot_id,
	                                           GenerateIDList(deleted_file_ids)));
	earlier_deletions->ThrowIfError("Failed to get inlined deletions of deleted data files from DuckLake: ");
	for (auto &row : *earlier_deletions) {
		auto &entry = deleted_files.at(row.GetValue<idx_t>(0)).get();
		entry.inlined_file_deletions[row.GetValue<idx_t>(1)] = row.GetValue<idx_t>(2);
	}
	return files;
}

void DuckLakeMetadataManager::ReadEarlierDeleteFiles(DuckLakeTableEntry &table, DuckLakeSnapshot end_snapshot,
                                                     vector<DuckLakeDeleteScanEntry> &files,
                                                     const vector<idx_t> &copied_entries,
                                                     const DuckLakeBranchChain &chain) {
	auto table_id = table.GetTableId();
	unordered_map<idx_t, reference<DuckLakeDeleteScanEntry>> entries;
	vector<string> file_filters;
	for (auto position : copied_entries) {
		auto &entry = files[position];
		entries.emplace(entry.file_id.index, entry);
		file_filters.push_back(StringUtil::Format("(data_file_id = %d AND begin_snapshot < %d)", entry.file_id.index,
		                                          entry.snapshot_id.GetIndex()));
	}
	// one file per begin below the chosen file, the later segment and id are the cumulative one of an equal begin
	auto filter = StringUtil::Format("table_id = %d AND (%s)", table_id.index, StringUtil::Join(file_filters, " OR "));
	auto query = StringUtil::Format(
	    "SELECT earlier.data_file_id, earlier.begin_snapshot, earlier.begin_segment, %s\nFROM (%s) earlier",
	    GetDeleteFileSelectList("earlier"), ChosenDeleteFiles(chain, DeleteFiles(table_id, chain), filter, true));
	auto result = Query(end_snapshot, query);
	result->ThrowIfError("Failed to get the earlier delete files from DuckLake: ");
	for (auto &row : *result) {
		idx_t col_idx = 0;
		auto &entry = entries.at(row.GetValue<idx_t>(col_idx++)).get();
		DuckLakeEarlierDeleteFile earlier;
		earlier.begin_snapshot = row.GetValue<idx_t>(col_idx++);
		auto begin_segment = OptIdx(row, col_idx++);
		// a date past the cap of the writer's segment never applied, the chosen file dates the rows from its begin on
		earlier.snapshot_max = chain.SnapshotBound(begin_segment, entry.snapshot_id.GetIndex() - 1);
		earlier.file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		entry.earlier_delete_files.push_back(std::move(earlier));
	}
}

set<idx_t> DuckLakeMetadataManager::GetTableRewriteSnapshots(TableIndex table_id, DuckLakeSnapshot start_snapshot,
                                                             DuckLakeSnapshot snapshot,
                                                             optional_ptr<const DuckLakeBranchChain> read_chain) {
	// the four feed scans of table_changes read their file lists concurrently, the lock makes them share one lookup
	lock_guard<mutex> guard(rewrite_snapshots_memo_lock);
	auto memo_key = make_pair(table_id.index, make_pair(start_snapshot.snapshot_id, snapshot.snapshot_id));
	// the memo is keyed by snapshot ids of the attached chain, another chain numbers other commits alike
	if (!read_chain) {
		auto entry = rewrite_snapshots_memo.find(memo_key);
		if (entry != rewrite_snapshots_memo.end()) {
			return entry->second;
		}
	}
	auto result = Query(
	    GetRewriteSnapshotsQuery(table_id, start_snapshot.snapshot_id, snapshot.snapshot_id, ReadChain(read_chain)));
	result->ThrowIfError("Failed to get rewrite snapshots from DuckLake: ");
	set<idx_t> rewrite_snapshots;
	for (auto &row : *result) {
		rewrite_snapshots.insert(row.GetValue<idx_t>(0));
	}
	if (!read_chain) {
		rewrite_snapshots_memo.emplace(memo_key, rewrite_snapshots);
	}
	return rewrite_snapshots;
}

void DuckLakeMetadataManager::ClearRewriteSnapshotsMemo() {
	lock_guard<mutex> guard(rewrite_snapshots_memo_lock);
	rewrite_snapshots_memo.clear();
}

string DuckLakeMetadataManager::GetRewriteSnapshotsQuery(TableIndex table_id, idx_t first_snapshot, idx_t last_snapshot,
                                                         const DuckLakeBranchChain &chain) const {
	// a rewrite stays out of the change feed while its snapshot exists, since the files it ended stay until then
	// quoted names are stripped so a table name cannot spoof the rewrite marker
	return StringUtil::Format(R"(
SELECT changes.snapshot_id
FROM {METADATA_CATALOG}.ducklake_snapshot_changes changes
JOIN {METADATA_CATALOG}.ducklake_snapshot snap ON snap.snapshot_id = changes.snapshot_id
WHERE changes.snapshot_id >= %d AND changes.snapshot_id <= %d%s
AND ',' || regexp_replace(changes.changes_made, '"[^"]*"', '', 'g') || ',' LIKE '%%,rewrite_delete:%d,%%'
)",
	                          first_snapshot, last_snapshot,
	                          BranchLineageFilter(chain, "changes") + BranchLineageFilter(chain, "snap"),
	                          table_id.index);
}

vector<DuckLakeFileListExtendedEntry>
DuckLakeMetadataManager::GetExtendedFilesForTable(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                                  const FilterPushdownInfo *filter_info,
                                                  optional_ptr<const vector<DuckLakeProjectedColumn>> projection) {
	vector<idx_t> runtime_filter_stats_columns;
	auto query =
	    GenerateFileListQuery(table, snapshot, filter_info, {}, runtime_filter_stats_columns, FileListType::EXTENDED);
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to get extended data file list from DuckLake: ");
	vector<DuckLakeFileListExtendedEntry> files;
	for (auto &row : *result) {
		DuckLakeFileListExtendedEntry file_entry;
		file_entry.file_id = DataFileIndex(row.GetValue<idx_t>(0));
		if (!row.IsNull(1)) {
			file_entry.delete_file_id = DataFileIndex(row.GetValue<idx_t>(1));
		}
		file_entry.row_count = row.GetValue<idx_t>(2);
		idx_t col_idx = 3;
		file_entry.file = ReadDataFile(table, row, col_idx, IsEncrypted());
		file_entry.row_id_start = OptIdx(row, col_idx++);
		file_entry.mapping_id = ReadMappingId(row, col_idx);
		file_entry.delete_file = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		file_entry.delete_file_begin_snapshot = OptIdx(row, col_idx++);
		files.push_back(std::move(file_entry));
	}
	return files;
}

void DuckLakeMetadataManager::SetPartitionSchemaVersions(DuckLakeTableEntry &table,
                                                         vector<DuckLakeCompactionFileEntry> &files) {
	// only the files written with an older partition spec need the schema version of that spec
	auto partition_data = table.GetPartitionData();
	unordered_map<idx_t, idx_t> file_indexes;
	for (idx_t file_idx = 0; file_idx < files.size(); file_idx++) {
		auto &partition_id = files[file_idx].file.partition_id;
		if (partition_id.IsValid() && (!partition_data || partition_data->partition_id != partition_id.GetIndex())) {
			file_indexes.emplace(files[file_idx].file.id.index, file_idx);
		}
	}
	if (file_indexes.empty()) {
		return;
	}
	set<DataFileIndex> file_ids;
	for (auto &entry : file_indexes) {
		file_ids.insert(DataFileIndex(entry.first));
	}
	// from 2.0 on a spec ends in its companion, the earliest end of the chain closes its range
	auto &catalog = transaction.GetCatalog();
	string partition_specs = "{METADATA_CATALOG}.ducklake_partition_info";
	if (catalog.SupportsRowVisibility()) {
		auto &chain = catalog.AttachedChain();
		partition_specs =
		    StringUtil::Format(R"((
	SELECT p.partition_id, p.table_id, p.begin_snapshot, (
		SELECT MIN(e.end_snapshot)
		FROM {METADATA_CATALOG}.ducklake_partition_visibility e
		WHERE e.partition_id = p.partition_id AND e.row_branch_id = p.branch_id AND e.row_snapshot = p.begin_snapshot
		  AND %s
	) AS end_snapshot
	FROM {METADATA_CATALOG}.ducklake_partition_info p
	WHERE %s
))",
		                       ChainConjunct(chain, "e", "end_snapshot"), ChainConjunct(chain, "p", "begin_snapshot"));
	}
	auto result = Query(StringUtil::Format(R"(
WITH snapshot_ranges AS (
	SELECT
		begin_snapshot,
		COALESCE(
			LEAD(begin_snapshot) OVER (ORDER BY begin_snapshot ASC),
			9223372036854775807
		) AS end_snapshot,
		schema_version
	FROM {METADATA_CATALOG}.ducklake_schema_versions
	WHERE table_id=%d%s
)
SELECT data.data_file_id, partition_sr.schema_version
FROM %s data
JOIN %s partition_spec
	ON data.partition_id = partition_spec.partition_id AND data.table_id = partition_spec.table_id
JOIN snapshot_ranges partition_sr
	ON (partition_spec.end_snapshot IS NULL OR partition_spec.begin_snapshot < partition_spec.end_snapshot)
	AND COALESCE(partition_spec.end_snapshot - 1, data.begin_snapshot) >= partition_sr.begin_snapshot
	AND COALESCE(partition_spec.end_snapshot - 1, data.begin_snapshot) < partition_sr.end_snapshot
WHERE data.data_file_id IN (%s)
)",
	                                       table.GetTableId().index, SchemaVersionsLineageFilter(""),
	                                       DataFiles(table.GetTableId()), partition_specs, GenerateIDList(file_ids)));
	result->ThrowIfError("Failed to get the partition schema versions of compaction files from DuckLake: ");
	for (auto &row : *result) {
		auto entry = file_indexes.find(row.GetValue<idx_t>(0));
		if (entry != file_indexes.end()) {
			files[entry->second].partition_schema_version = row.GetValue<idx_t>(1);
		}
	}
}

vector<DuckLakeCompactionFileEntry> DuckLakeMetadataManager::GetFilesForCompaction(DuckLakeTableEntry &table,
                                                                                   CompactionType type,
                                                                                   double deletion_threshold,
                                                                                   DuckLakeSnapshot snapshot,
                                                                                   DuckLakeFileSizeOptions options) {
	auto table_id = table.GetTableId();
	// Determine the effective max file size threshold for filtering
	idx_t effective_max_file_size =
	    options.max_file_size.IsValid() ? options.max_file_size.GetIndex() : options.target_file_size;
	string data_select_list = "data.data_file_id, data.record_count, data.row_id_start, data.begin_snapshot, "
	                          "data.end_snapshot, data.mapping_id, sr.schema_version , data.partial_max, "
	                          "data.partition_id, partition_info.keys, " +
	                          GetDataFileSelectList("data");
	string delete_select_list = "del.data_file_id AS del_data_file_id,"
	                            "del.delete_file_id AS del_delete_file_id, "
	                            "del.delete_count, "
	                            "del.begin_snapshot AS del_begin_snapshot, "
	                            "del.end_snapshot AS del_end_snapshot, "
	                            "del.partial_max AS del_partial_max, " +
	                            GetDeleteFileSelectList("del");
	string select_list = data_select_list + ", " + delete_select_list;

	string candidate_files_cte;
	string data_file_source = DataFiles(table_id) + " data";
	string delete_file_filter;
	auto branch_guard = CompactionBranchGuard(type, table_id);
	string file_filter_clause =
	    " AND data.end_snapshot IS NULL" + branch_guard + OwnSegmentFilter("data.begin_segment");
	auto partition_value_filter = StringUtil::Format("\n\tWHERE table_id=%d", table_id.index);

	map<idx_t, set<idx_t>> inlined_deletions;

	// Add file filtering for MERGE_ADJACENT_TABLES compaction
	if (type == CompactionType::MERGE_ADJACENT_TABLES) {
		file_filter_clause += FileSizeFilter("data.file_size_bytes", options.min_file_size, effective_max_file_size);
		auto own_snapshots = AttachedSnapshotFilter();
		// filter on snapshot ids (commit order), not snapshot_time (transaction start), so late commits count as newer
		auto first_snapshot_at = [&](const Value &timestamp) {
			auto timestamp_tz = timestamp.GetValue<timestamp_tz_t>();
			auto timestamp_filter = DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(timestamp_tz.value));
			return StringUtil::Format("(SELECT COALESCE(MIN(snapshot_id), 9223372036854775807) FROM "
			                          "{METADATA_CATALOG}.ducklake_snapshot WHERE snapshot_time::TIMESTAMPTZ >= '%s'"
			                          "%s)",
			                          timestamp_filter, own_snapshots);
		};
		if (!options.newer_than.IsNull()) {
			file_filter_clause += " AND data.begin_snapshot >= " + first_snapshot_at(options.newer_than);
		}
		if (!options.older_than.IsNull()) {
			file_filter_clause += " AND data.begin_snapshot < " + first_snapshot_at(options.older_than);
		}
	} else if (type == CompactionType::REWRITE_DELETES) {
		// Load inlined row IDs before selecting rewrite candidates.
		inlined_deletions = ReadInlinedFileDeletions(table_id, snapshot);

		string inlined_candidates;
		if (!inlined_deletions.empty()) {
			inlined_candidates = StringUtil::Format(
			    R"(
					UNION
					SELECT file_id AS data_file_id
					FROM {METADATA_CATALOG}.%s
					WHERE %s
				)",
			    InlinedFileDeletionTableName(table_id), InlinedDeletionView("", to_string(snapshot.snapshot_id)));
		}

		candidate_files_cte = StringUtil::Format(
		    R"(
				candidate_files AS (
					SELECT data_file_id
					FROM %s
					WHERE table_id=%d AND end_snapshot IS NULL%s
				),
			)",
		    DeleteFiles(table_id), table_id.index, inlined_candidates);

		data_file_source =
		    StringUtil::Format("candidate_files\nJOIN %s data USING (data_file_id)", DataFiles(table_id));
		delete_file_filter = " AND end_snapshot IS NULL";
		partition_value_filter = "\n\tWHERE data_file_id IN (SELECT data_file_id FROM candidate_files)";
	}

	auto query = StringUtil::Format(R"(
WITH %ssnapshot_ranges AS (
	SELECT
		begin_snapshot,
		COALESCE(
			LEAD(begin_snapshot) OVER (ORDER BY begin_snapshot ASC),
			9223372036854775807
		) AS end_snapshot,
		schema_version
	FROM {METADATA_CATALOG}.ducklake_schema_versions
	WHERE table_id=%d%s
	ORDER BY begin_snapshot ASC
)
SELECT %s
FROM %s
LEFT JOIN snapshot_ranges sr
	ON COALESCE(data.partial_max, data.begin_snapshot) >= sr.begin_snapshot
	AND COALESCE(data.partial_max, data.begin_snapshot) < sr.end_snapshot
LEFT JOIN (
	SELECT *
	FROM %s
	WHERE table_id=%d%s
) del USING (data_file_id)
LEFT JOIN (
	SELECT data_file_id, ARRAY_AGG(partition_value ORDER BY partition_key_index ASC) keys
	FROM {METADATA_CATALOG}.ducklake_file_partition_value%s
	GROUP BY data_file_id
) partition_info USING (data_file_id)
WHERE data.table_id=%d %s
ORDER BY data.begin_snapshot ASC, data.row_id_start ASC, data.data_file_id ASC, del.begin_snapshot ASC
	)",
	                                candidate_files_cte, table_id.index, SchemaVersionsLineageFilter(""), select_list,
	                                data_file_source, DeleteFiles(table_id), table_id.index, delete_file_filter,
	                                partition_value_filter, table_id.index, file_filter_clause);
	auto result = Query(query);
	result->ThrowIfError("Failed to get compaction file list from DuckLake: ");
	vector<DuckLakeCompactionFileEntry> files;
	for (auto &row : *result) {
		idx_t col_idx = 0;
		DuckLakeCompactionFileEntry new_entry;
		// parse the data file
		new_entry.file.id = DataFileIndex(row.GetValue<idx_t>(col_idx++));
		new_entry.file.row_count = row.GetValue<idx_t>(col_idx++);
		new_entry.file.row_id_start = OptIdx(row, col_idx++);
		new_entry.file.begin_snapshot = row.GetValue<idx_t>(col_idx++);
		new_entry.file.end_snapshot = OptIdx(row, col_idx++);
		new_entry.file.mapping_id = ReadMappingId(row, col_idx);
		new_entry.schema_version = row.GetValue<idx_t>(col_idx++);
		new_entry.max_partial_file_snapshot = OptIdx(row, col_idx++);
		new_entry.file.partition_id = OptIdx(row, col_idx++);
		if (!row.IsNull(col_idx)) {
			auto list_val = row.GetValue<Value>(col_idx);
			for (auto &entry : ListValue::GetChildren(list_val)) {
				new_entry.file.partition_values.push_back(entry);
			}
		}
		col_idx++;
		new_entry.file.data = ReadDataFile(table, row, col_idx, IsEncrypted());
		if (files.empty() || files.back().file.id != new_entry.file.id) {
			// new file - push it into the file list
			files.push_back(std::move(new_entry));
		}
		auto &file_entry = files.back();
		// parse the delete file (if any)
		if (row.IsNull(col_idx)) {
			// no delete file
			continue;
		}
		DuckLakeCompactionDeleteFileData delete_file;
		delete_file.id = DataFileIndex(row.GetValue<idx_t>(col_idx++));
		delete_file.delete_file_id = DataFileIndex(row.GetValue<idx_t>(col_idx++));
		delete_file.row_count = row.GetValue<idx_t>(col_idx++);
		delete_file.begin_snapshot = row.GetValue<idx_t>(col_idx++);
		delete_file.end_snapshot = OptIdx(row, col_idx++);
		delete_file.max_snapshot = OptIdx(row, col_idx++);
		delete_file.data = ReadDeleteFile(table, row, col_idx, IsEncrypted());
		file_entry.delete_files.push_back(std::move(delete_file));
	}

	if (type == CompactionType::MERGE_ADJACENT_TABLES && !branch_guard.empty()) {
		// a merge drops the rows of its sources, so a file that began at or below the youngest fork on the branch stays
		auto youngest_fork =
		    DuckLakeBranchChain::YoungestFork(LoadBranches(), transaction.GetCatalog().AttachedBranchId());
		if (youngest_fork.IsValid()) {
			auto inherited = [&](const DuckLakeCompactionFileEntry &entry) {
				return entry.file.begin_snapshot <= youngest_fork.GetIndex();
			};
			files.erase(std::remove_if(files.begin(), files.end(), inherited), files.end());
		}
	}

	if (type == CompactionType::REWRITE_DELETES) {
		for (auto &file : files) {
			auto entry = inlined_deletions.find(file.file.id.index);
			if (entry != inlined_deletions.end()) {
				file.inlined_file_deletions = std::move(entry->second);
				file.has_inlined_deletions = true;
			}
		}
	} else if (!files.empty()) {
		auto files_with_deletions = GetFileIdsWithInlinedDeletions(table_id, snapshot);
		for (auto &file : files) {
			if (files_with_deletions.count(file.file.id.index)) {
				file.has_inlined_deletions = true;
			}
		}
	}

	SetPartitionSchemaVersions(table, files);

	if (type == CompactionType::REWRITE_DELETES) {
		vector<DuckLakeCompactionFileEntry> rewrite_candidates;
		rewrite_candidates.reserve(files.size());
		for (auto &file : files) {
			idx_t active_delete_count = 0;
			if (!file.delete_files.empty() && !file.delete_files.back().end_snapshot.IsValid()) {
				active_delete_count = file.delete_files.back().row_count;
			}
			auto total_delete_count = active_delete_count + file.inlined_file_deletions.size();
			if (file.file.row_count > 0) {
				file.delete_ratio = static_cast<double>(total_delete_count) / static_cast<double>(file.file.row_count);
			}
			if (total_delete_count > 0 && file.delete_ratio >= deletion_threshold) {
				rewrite_candidates.push_back(std::move(file));
			}
		}
		return rewrite_candidates;
	}

	return files;
}

//! Ends the live rows of a table that keeps its ranges inline
template <class T>
static string FlushDrop(const string &metadata_table_name, const string &id_name, const set<T> &dropped_entries) {
	if (dropped_entries.empty()) {
		return {};
	}
	auto dropped_id_list = GenerateIDList(dropped_entries);

	return StringUtil::Format(
	    R"(UPDATE {METADATA_CATALOG}.%s SET end_snapshot = {SNAPSHOT_ID} WHERE end_snapshot IS NULL AND %s IN (%s);)",
	    metadata_table_name, id_name, dropped_id_list);
}

//! Ends the live version rows of a kind with the given ids, inline in 1.x and in the row companion from 2.0 on
template <class T>
static string EndRowsById(const DuckLakeBranchChain &chain, const string &kind, const string &id_name,
                          const set<T> &ids, bool row_visibility) {
	if (!row_visibility) {
		return FlushDrop(DuckLakeMetadataManager::RowTableName(kind), id_name, ids);
	}
	if (ids.empty()) {
		return {};
	}
	return DuckLakeMetadataManager::EndRows(chain, kind,
	                                        StringUtil::Format("t.%s IN (%s)", id_name, GenerateIDList(ids)));
}

//! Ends the live data or delete files the ids select, inline before the file events and with a delete event after
template <class T>
static string EndFiles(bool delete_files, const string &id_name, const set<T> &ids, bool file_events,
                       const DuckLakeBranchChain &chain) {
	if (!file_events) {
		return FlushDrop(delete_files ? "ducklake_delete_file" : "ducklake_data_file", id_name, ids);
	}
	return DuckLakeMetadataManager::FileEndEvents(
	    chain, delete_files ? "ducklake_delete_file_visibility" : "ducklake_file_visibility",
	    delete_files ? "delete_file_id" : "data_file_id", id_name, GenerateIDList(ids), "{SNAPSHOT_ID}");
}

string DuckLakeMetadataManager::DropSchemas(const set<SchemaIndex> &ids, bool row_visibility,
                                            const DuckLakeBranchChain &chain) {
	return EndRowsById(chain, "schema", "schema_id", ids, row_visibility);
}

string DuckLakeMetadataManager::DropTables(const set<TableIndex> &ids, bool renamed, bool file_events,
                                           bool row_visibility, const DuckLakeBranchChain &chain) {
	string batch_query = EndRowsById(chain, "table", "table_id", ids, row_visibility);
	if (renamed) {
		return batch_query;
	}
	// the rows a table owns are named by its id, a drop commits on main alone
	batch_query += EndRowsById(chain, "partition", "table_id", ids, row_visibility);
	batch_query += EndRowsById(chain, "column", "table_id", ids, row_visibility);
	batch_query += EndRowsById(chain, "column_tag", "table_id", ids, row_visibility);
	batch_query += EndFiles(false, "table_id", ids, file_events, chain);
	// only the delete files the committing branch wrote get an end
	batch_query += EndFiles(true, "table_id", ids, file_events, chain.OwnSegment());
	batch_query += EndRowsById(chain, "tag", "object_id", ids, row_visibility);
	batch_query += EndRowsById(chain, "sort", "table_id", ids, row_visibility);
	return batch_query;
}

string DuckLakeMetadataManager::DropViews(const set<TableIndex> &ids, bool renamed, bool drop_view_column_tags,
                                          bool row_visibility, const DuckLakeBranchChain &chain) {
	string batch_query = EndRowsById(chain, "view", "view_id", ids, row_visibility);
	if (renamed) {
		return batch_query;
	}
	batch_query += EndRowsById(chain, "tag", "object_id", ids, row_visibility);
	if (drop_view_column_tags) {
		batch_query += EndRowsById(chain, "view_column_tag", "view_id", ids, row_visibility);
	}
	return batch_query;
}

void DuckLakeMetadataManager::SubstituteCatalogPlaceholders(string &query) const {
	auto &ducklake_catalog = transaction.GetCatalog();
	auto catalog_identifier = SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataDatabaseName());
	auto schema_identifier = SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataSchemaName());
	SubstituteCatalogPlaceholders(query, catalog_identifier + "." + schema_identifier);
}

void DuckLakeMetadataManager::SubstituteCatalogPlaceholders(string &query, const string &metadata_catalog) const {
	auto &ducklake_catalog = transaction.GetCatalog();
	auto catalog_identifier = SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataDatabaseName());
	auto catalog_literal = SQLString::ToString(ducklake_catalog.MetadataDatabaseName().GetIdentifierName());
	// the metadata schema is unset until the metadata catalog is attached and its default schema is known
	auto &metadata_schema = ducklake_catalog.MetadataSchemaName();
	auto schema_literal = SQLString::ToString(metadata_schema.IsSet() ? metadata_schema.GetIdentifierName() : string());
	auto metadata_path = SQLString::ToString(ducklake_catalog.MetadataPath());
	auto data_path = SQLString::ToString(ducklake_catalog.DataPath());

	query = DuckLakeUtil::ReplacePlaceholders(query, {{"{METADATA_CATALOG_NAME_LITERAL}", catalog_literal},
	                                                  {"{METADATA_CATALOG_NAME_IDENTIFIER}", catalog_identifier},
	                                                  {"{METADATA_SCHEMA_NAME_LITERAL}", schema_literal},
	                                                  {"{METADATA_CATALOG}", metadata_catalog},
	                                                  {"{METADATA_PATH}", metadata_path},
	                                                  {"{DATA_PATH}", data_path}});
}

static vector<pair<string, string>> SnapshotReplacements(const DuckLakeSnapshot &snapshot) {
	return {{"{SNAPSHOT_ID}", to_string(snapshot.snapshot_id)},
	        {"{SCHEMA_VERSION}", to_string(snapshot.schema_version)},
	        {"{NEXT_CATALOG_ID}", to_string(snapshot.next_catalog_id)},
	        {"{NEXT_FILE_ID}", to_string(snapshot.next_file_id)},
	        {"{BRANCH_ID}", to_string(snapshot.branch_id)}};
}

static string CurrentTimeLiteral() {
	return Value::TIMESTAMPTZ(timestamp_tz_t(Timestamp::GetCurrentTimestamp())).ToSQLString();
}

void DuckLakeMetadataManager::SubstituteSnapshotPlaceholders(const DuckLakeSnapshot &snapshot, string &query) {
	auto replacements = SnapshotReplacements(snapshot);
	if (query.find("{SNAPSHOT_TIME}") != string::npos) {
		replacements.emplace_back("{SNAPSHOT_TIME}", CurrentTimeLiteral());
	}
	query = DuckLakeUtil::ReplacePlaceholders(query, replacements);
}

string DuckLakeMetadataManager::FillSnapshotIds(const DuckLakeSnapshot &snapshot, const string &statement) {
	return DuckLakeUtil::ReplacePlaceholders(statement, SnapshotReplacements(snapshot));
}

string DuckLakeMetadataManager::SnapshotTimeSql() const {
	return CurrentTimeLiteral();
}

void DuckLakeMetadataManager::SubstituteTransactionPlaceholders(DuckLakeSnapshot snapshot, string &query) const {
	auto commit_info = transaction.GetCommitInfo();
	auto replacements = SnapshotReplacements(snapshot);
	if (query.find("{SNAPSHOT_TIME}") != string::npos) {
		replacements.emplace_back("{SNAPSHOT_TIME}", SnapshotTimeSql());
	}
	replacements.emplace_back("{AUTHOR}", DuckLakeUtil::TextLiteralOrNull(commit_info.author));
	replacements.emplace_back("{COMMIT_MESSAGE}", DuckLakeUtil::TextLiteralOrNull(commit_info.commit_message));
	replacements.emplace_back("{COMMIT_EXTRA_INFO}", DuckLakeUtil::TextLiteralOrNull(commit_info.commit_extra_info));
	query = DuckLakeUtil::ReplacePlaceholders(query, replacements);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Execute(DuckLakeSnapshot snapshot, string &query) {
	return Query(snapshot, query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Execute(string &query) {
	return Query(query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ExecuteWithoutWaiting(DuckLakeSnapshot snapshot, string &query) {
	return Execute(snapshot, query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ExecuteDropInTransaction(string &query) {
	return ExecuteInTransaction(query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ExecuteInTransaction(string &query) {
	auto batch = "BEGIN TRANSACTION;\n" + query + "\nCOMMIT;";
	auto result = Query(batch);
	if (result->HasError()) {
		// a failed statement keeps the transaction open until it is rolled back
		Query("ROLLBACK;");
	}
	return result;
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Query(DuckLakeSnapshot snapshot, string &query) {
	SubstituteTransactionPlaceholders(snapshot, query);
	return Query(query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Query(string &query) {
	SubstituteCatalogPlaceholders(query);
	return transaction.ExecuteRaw(query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Execute(string &&query) {
	return Execute(query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Query(DuckLakeSnapshot snapshot, string &&query) {
	return Query(snapshot, query);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::Query(string &&query) {
	return Query(query);
}

string DuckLakeMetadataManager::DropMacros(const set<MacroIndex> &ids, bool row_visibility,
                                           const DuckLakeBranchChain &chain) {
	return EndRowsById(chain, "macro", "macro_id", ids, row_visibility);
}

string DuckLakeMetadataManager::WriteNewSchemas(const vector<DuckLakeSchemaInfo> &new_schemas,
                                                const vector<DuckLakePath> &resolved_paths, bool supports_v1_1_metadata,
                                                bool row_visibility, const DuckLakeBranchChain &chain) {
	if (new_schemas.empty()) {
		throw InternalException("No schemas to create - should be handled elsewhere");
	}
	if (resolved_paths.size() != new_schemas.size()) {
		throw InternalException("WriteNewSchemas: resolved_paths size mismatch");
	}
	vector<string> schema_values;
	for (idx_t i = 0; i < new_schemas.size(); ++i) {
		auto &new_schema = new_schemas[i];
		auto &path = resolved_paths[i];
		auto schema_value =
		    StringUtil::Format("(%d, '%s', {SNAPSHOT_ID}, %s%s, %s, %s", new_schema.id.index, new_schema.uuid,
		                       row_visibility ? "" : "NULL, ", SQLString(new_schema.name.GetIdentifierName()),
		                       SQLString(path.path), DuckLakeUtil::BoolLiteral(path.path_is_relative));
		if (supports_v1_1_metadata) {
			schema_value += new_schema.parent_id.IsValid() ? StringUtil::Format(", %d", new_schema.parent_id.index)
			                                               : string(", NULL");
		}
		if (row_visibility) {
			schema_value += StringUtil::Format(", %d", chain.BranchId());
		}
		schema_values.push_back(schema_value + ")");
	}
	string columns = row_visibility ? "schema_id, schema_uuid, begin_snapshot, schema_name, path, path_is_relative"
	                                : "schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, "
	                                  "path_is_relative";
	if (supports_v1_1_metadata) {
		columns += ", parent_schema_id";
	}
	if (row_visibility) {
		columns += ", branch_id";
	}
	return InsertValuesSql("ducklake_schema (" + columns + ")", schema_values);
}

//! The insert target of the column rows, a 2.0 row carries its birth branch instead of an end
static string ColumnInsertColumns(bool row_visibility) {
	if (!row_visibility) {
		return "ducklake_column";
	}
	return "ducklake_column (column_id, begin_snapshot, table_id, column_order, column_name, column_type, "
	       "initial_default, default_value, nulls_allowed, parent_column, default_value_type, default_value_dialect, "
	       "branch_id)";
}

static void ColumnToSQLRecursive(const DuckLakeColumnInfo &column, TableIndex table_id, optional_idx parent,
                                 const string &end_snapshot, bool row_visibility, idx_t branch_id,
                                 vector<string> &result) {
	string parent_idx = DuckLakeUtil::OptionalIdxOrNull(parent);

	string initial_default_val = DuckLakeUtil::TextLiteralOrNull(column.initial_default);

	string default_val = "'NULL'";
	string default_val_system = "'duckdb'";
	string default_val_type = "'" + column.default_value_type + "'";

	if (!column.default_value.IsNull()) {
		auto value = column.default_value.GetValue<string>();
		if (column.default_value_type == "literal" && value == "NULL") {
			// the text NULL marks a missing default, so this constant is stored as an expression
			default_val = SQLString::ToString(column.default_value.ToSQLString());
			default_val_type = "'expression'";
		} else if (column.default_value_type == "literal") {
			default_val = SQLString::ToString(value);
		} else if (column.default_value_type == "expression") {
			if (value.empty()) {
				// LCOV_EXCL_START
				default_val = "''";
				// LCOV_EXCL_STOP
			} else {
				default_val = SQLString::ToString(Parser::GetBuiltinParser().ParseSingleExpression(value)->ToString());
			}
		} else {
			// LCOV_EXCL_START
			throw InvalidInputException("Expression type %s not implemented for default value",
			                            column.default_value_type);
			// LCOV_EXCL_STOP
		}
	}

	auto column_id = column.id.index;
	auto column_order = column_id;

	auto nulls_allowed = DuckLakeUtil::BoolLiteral(column.nulls_allowed);
	// a 2.0 row ends in the companion table, the end value only goes into the rows of the older layouts
	string end_value = row_visibility ? string() : end_snapshot + ", ";
	result.push_back(StringUtil::Format(
	    "(%d, {SNAPSHOT_ID}, %s%d, %d, %s, %s, %s, %s, %s, %s, %s, %s%s)", column_id, end_value, table_id.index,
	    column_order, SQLString(column.name.GetIdentifierName()), SQLString(column.type), initial_default_val,
	    default_val, nulls_allowed, parent_idx, default_val_type, default_val_system,
	    row_visibility ? StringUtil::Format(", %d", branch_id) : ""));
	for (auto &child : column.children) {
		ColumnToSQLRecursive(child, table_id, column_id, end_snapshot, row_visibility, branch_id, result);
	}
}

//! The ends of a column and its nested fields at the snapshot they are born in
static void ColumnEndsRecursive(const DuckLakeColumnInfo &column, TableIndex table_id, idx_t branch_id,
                                vector<string> &result) {
	result.push_back(StringUtil::Format("(%d, %d, %d, %d, {SNAPSHOT_ID}, {SNAPSHOT_ID})", branch_id, table_id.index,
	                                    column.id.index, branch_id));
	for (auto &child : column.children) {
		ColumnEndsRecursive(child, table_id, branch_id, result);
	}
}

string DuckLakeMetadataManager::GetColumnTypeInternal(const LogicalType &column_type) {
	auto &overrides = GetMetadataProfile().column_type_overrides;
	auto entry = overrides.find(column_type.id());
	if (entry != overrides.end()) {
		return entry->second;
	}
	return column_type.ToString();
}

bool DuckLakeMetadataManager::IsDuckDBMetadataType(const string &metadata_type) {
	auto type = StringUtil::Lower(metadata_type);
	return type.empty() || type == "duckdb" || type == "quack" || type == "quack_scanner";
}

string DuckLakeMetadataManager::CastColumnToTarget(const string &column, const LogicalType &type) {
	auto &metadata_type = transaction.GetCatalog().MetadataType();
	// a column created with an overridden type is cast back like on any other database
	auto storage_type = DuckLakeUtil::GetInlinedStorageType(*this, type);
	bool type_overridden = GetMetadataProfile().column_type_overrides.count(storage_type.id());
	if (!type_overridden && IsDuckDBMetadataType(metadata_type)) {
		// older versions stored struct fields in the order of an ALTER, which a cast by field name restores
		return DuckLakeTypes::IsNested(type) ? "CAST(" + column + " AS " + type.ToString() + ")" : column;
	}
	auto expression = column;
	if (type.id() == LogicalTypeId::VARCHAR && !TypeIsNativelySupported(type)) {
		// Postgres stores VARCHAR and JSON as BYTEA.
		expression = "decode(" + expression + ")";
	}
	expression = "CAST(" + expression + " AS " + storage_type.ToString() + ")";
	if (storage_type != type) {
		expression = DuckLakeUtil::InlinedVariantExpression(expression, type, false);
	}
	return expression;
}

string DuckLakeMetadataManager::InlinedFlushSource(const DuckLakeInlinedTableInfo &inlined_table,
                                                   const DuckLakeTableEntry &table, idx_t branch_id) {
	auto col_names = InlinedColNames();
	vector<string> projection {SQLIdentifier::ToString(col_names.row_id),
	                           SQLIdentifier::ToString(col_names.begin_snapshot),
	                           SQLIdentifier::ToString(col_names.end_snapshot)};
	bool has_casts = false;
	for (auto &col : table.GetColumns().Physical()) {
		auto name = SQLIdentifier::ToString(col.Name());
		auto typed_column = CastColumnToTarget(name, col.Type());
		if (typed_column != name) {
			has_casts = true;
			typed_column += " AS " + name;
		}
		projection.push_back(typed_column);
	}
	string filter;
	auto local_deletes = transaction.GetInlinedDeletes(table.GetTableId(), inlined_table.table_name);
	if (local_deletes && !local_deletes->rows.empty()) {
		// rows deleted by this transaction are not flushed, passing the ids as one string keeps planning cheap
		filter = StringUtil::Format(" WHERE NOT (%s IN (SELECT CAST(unnest(string_split(ids, ',')) AS BIGINT) FROM "
		                            "(SELECT %s AS ids)) AND (%s IS NULL OR %s > {SNAPSHOT_ID}))",
		                            col_names.row_id, SQLString(GenerateIDList(local_deletes->rows, ",")),
		                            col_names.end_snapshot, col_names.end_snapshot);
	}
	auto source = InlinedRowSource(inlined_table, branch_id);
	if (!has_casts && filter.empty()) {
		return source;
	}
	return StringUtil::Format("(SELECT %s FROM %s inlined_data%s)", StringUtil::Join(projection, ", "), source, filter);
}

string DuckLakeMetadataManager::InlinedFlushOrder(const string &sort_order_sql) const {
	auto col_names = InlinedColNames();
	auto order = StringUtil::Format("%s ASC NULLS LAST, %s ASC NULLS LAST", col_names.row_id, col_names.begin_snapshot);
	return sort_order_sql.empty() ? order : sort_order_sql + ", " + order;
}

string DuckLakeMetadataManager::GetColumnType(const DuckLakeColumnInfo &col) {
	auto column_type = DuckLakeTypes::FromColumnInfo(col);
	if (!TypeIsNativelySupported(column_type)) {
		// scalars including VARIANT get a backend type, nested types are stored as text
		auto storage_type = DuckLakeUtil::GetInlinedStorageType(*this, column_type);
		if (!storage_type.IsNested()) {
			return GetColumnTypeInternal(storage_type);
		}
		return "VARCHAR";
	}
	return GetColumnTypeInternal(column_type);
}

Identifier DuckLakeMetadataManager::InlinedTableNameFor(idx_t table_id, idx_t schema_version, idx_t branch_id) {
	auto name = StringUtil::Format("ducklake_inlined_data_%d_%d", table_id, schema_version);
	if (branch_id != 0) {
		// main is branch 0 and registers names of two parts
		name += "_" + to_string(branch_id);
	}
	return Identifier(name);
}

optional_idx DuckLakeMetadataManager::ParseInlinedTableName(const string &name, idx_t &schema_version,
                                                            optional_idx &branch_id) {
	const string prefix = "ducklake_inlined_data_";
	if (!StringUtil::StartsWith(name, prefix)) {
		return optional_idx();
	}
	auto parts = StringUtil::Split(name.substr(prefix.size()), '_');
	if (parts.size() != 2 && parts.size() != 3) {
		return optional_idx();
	}
	for (auto &part : parts) {
		if (part.empty() || !std::all_of(part.begin(), part.end(), StringUtil::CharacterIsDigit)) {
			return optional_idx();
		}
	}
	idx_t table_id;
	if (!TryCast::Operation<string_t, idx_t>(string_t(parts[0]), table_id) ||
	    !TryCast::Operation<string_t, idx_t>(string_t(parts[1]), schema_version)) {
		return optional_idx();
	}
	branch_id.SetInvalid();
	if (parts.size() == 3) {
		// main is branch 0 and registers names of two parts
		idx_t named_branch;
		if (!TryCast::Operation<string_t, idx_t>(string_t(parts[2]), named_branch) || named_branch == 0) {
			return optional_idx();
		}
		branch_id = named_branch;
	}
	return table_id;
}

string DuckLakeMetadataManager::InlinedRowSource(const Identifier &inlined_table_name,
                                                 const DuckLakeInlinedColNames &col_names, bool row_visibility,
                                                 idx_t branch_id) {
	auto source = "{METADATA_CATALOG}." + inlined_table_name;
	if (!row_visibility) {
		return source;
	}
	// the versions born on the branch with its end, at most one per version, under the end column name of 1.x
	auto kind = InlinedRowKind(inlined_table_name, col_names);
	return StringUtil::Format(R"((SELECT inlined_data.*, inlined_data_end.end_snapshot AS %s
FROM %s inlined_data
LEFT JOIN {METADATA_CATALOG}.ducklake_inlined_data_visibility inlined_data_end
    ON inlined_data_end.branch_id = %d AND %s AND inlined_data_end.row_branch_id = inlined_data.%s
       AND inlined_data_end.row_snapshot = inlined_data.%s
WHERE inlined_data.%s = %d))",
	                          col_names.end_snapshot, source, branch_id,
	                          KeyMatches(kind, "inlined_data_end", "inlined_data"), col_names.branch_id,
	                          col_names.begin_snapshot, col_names.branch_id, branch_id);
}

string DuckLakeMetadataManager::InlinedRowSource(const DuckLakeInlinedTableInfo &inlined_table, idx_t branch_id) const {
	if (!inlined_table.row_source.empty()) {
		return inlined_table.row_source;
	}
	return InlinedRowSource(inlined_table.table_name, InlinedColNames(),
	                        transaction.GetCatalog().SupportsRowVisibility(), branch_id);
}

DuckLakeInlinedColNames DuckLakeMetadataManager::InlinedColNames() const {
	auto &catalog = transaction.GetCatalog();
	return DuckLakeInlinedColNames(catalog.SupportsV1_1Metadata(), catalog.SupportsRowVisibility());
}

string DuckLakeMetadataManager::InlinedTableDdlSql(const Identifier &table_name, const string &column_defs,
                                                   const DuckLakeInlinedColNames &col_names, bool row_visibility) {
	if (!row_visibility) {
		return StringUtil::Format("CREATE TABLE IF NOT EXISTS {METADATA_CATALOG}.%s(%s BIGINT, %s BIGINT, "
		                          "%s BIGINT, %s);",
		                          table_name, col_names.row_id, col_names.begin_snapshot, col_names.end_snapshot,
		                          column_defs);
	}
	// the branch column comes last with a default, so a migrated table and a fresh one coincide
	return StringUtil::Format("CREATE TABLE IF NOT EXISTS {METADATA_CATALOG}.%s(%s BIGINT, %s BIGINT, %s, %s BIGINT "
	                          "DEFAULT 0);",
	                          table_name, col_names.row_id, col_names.begin_snapshot, column_defs, col_names.branch_id);
}

string DuckLakeMetadataManager::InlinedTableRegistrationTuple(idx_t table_id, const Identifier &table_name,
                                                              idx_t schema_version, bool row_visibility,
                                                              idx_t branch_id) {
	// from 2.0 on a registration ends with the snapshot and the branch that wrote it
	return StringUtil::Format("(%d, %s, %d%s)", table_id, SQLString(table_name.GetIdentifierName()), schema_version,
	                          row_visibility ? StringUtil::Format(", {SNAPSHOT_ID}, %d", branch_id) : "");
}

string
DuckLakeMetadataManager::MoveInlinedTablesSql(const DuckLakeBranchMerge &merge,
                                              const std::function<string(const string &)> &bounded_lock_wait_sql) {
	if (merge.inlined_tables.empty()) {
		return string();
	}
	DuckLakeInlinedColNames col_names(true);
	string renames;
	string updates;
	for (auto &table : merge.inlined_tables) {
		auto schema_version = table.schema_version;
		if (schema_version > merge.fork_schema_version) {
			// a version the branch raised moves with its snapshots, one it inherited stays
			schema_version += merge.schema_version_offset;
		}
		auto table_name = InlinedTableNameFor(table.table_id.index, schema_version, merge.moved_to);
		renames +=
		    StringUtil::Format("ALTER TABLE {METADATA_CATALOG}.%s RENAME TO %s;\n", table.table_name, table_name);
		updates += StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET %s = %llu%s;\n", table_name,
		                              col_names.branch_id, merge.moved_to,
		                              MovedSnapshotColumn(col_names.begin_snapshot.GetIdentifierName(), merge));
		updates += StringUtil::Format(
		    "UPDATE {METADATA_CATALOG}.ducklake_inlined_data_tables SET branch_id = %llu, table_name = %s, "
		    "schema_version = %llu%s WHERE branch_id = %llu AND table_name = %s;\n",
		    merge.moved_to, SQLString(table_name.GetIdentifierName()), schema_version,
		    MovedSnapshotColumn("begin_snapshot", merge), merge.branch.branch_id,
		    SQLString(table.table_name.GetIdentifierName()));
	}
	MarkPendingCacheClear();
	return bounded_lock_wait_sql(renames) + updates;
}

string DuckLakeMetadataManager::LatestInlinedTableQuery(idx_t table_id, bool row_visibility, idx_t branch_id) {
	// a branch reads the tables it registered itself
	auto registered = StringUtil::Format(
	    "table_id = %d%s", table_id, BirthChainFilter(row_visibility, DuckLakeBranchChain::OfBranch(branch_id), ""));
	return StringUtil::Format("SELECT table_name, schema_version FROM {METADATA_CATALOG}.ducklake_inlined_data_tables "
	                          "WHERE %s AND schema_version = ("
	                          "  SELECT MAX(schema_version) FROM {METADATA_CATALOG}.ducklake_inlined_data_tables "
	                          "WHERE %s)",
	                          registered, registered);
}

string DuckLakeMetadataManager::GetColumnDefinitions(const vector<DuckLakeColumnInfo> &columns) {
	// the DDL runs on the metadata database, whose keywords differ from DuckDB's
	return StringUtil::Join(columns, columns.size(), ", ", [&](const DuckLakeColumnInfo &col) {
		return StringUtil::Format("%s %s", col.name, GetColumnType(col));
	});
}

string DuckLakeMetadataManager::GetInlinedTableQuery(const DuckLakeTableInfo &table, const Identifier &table_name) {
	auto column_defs = GetColumnDefinitions(table.columns);
	// We created a table here, flag we need to clear our cache at commit
	MarkPendingCacheClear();
	return InlinedTableDdlSql(table_name, column_defs, InlinedColNames(),
	                          transaction.GetCatalog().SupportsRowVisibility());
}

static constexpr idx_t MAX_VALUES_LIST_LENGTH = 65536;

static string ChunkValuesStatements(const vector<string> &tuples,
                                    const std::function<string(const string &values)> &make_statement) {
	string result;
	string values;
	for (auto &tuple : tuples) {
		if (!values.empty()) {
			values += ", ";
		}
		values += tuple;
		if (values.size() >= MAX_VALUES_LIST_LENGTH) {
			result += make_statement(values);
			values.clear();
		}
	}
	if (!values.empty()) {
		result += make_statement(values);
	}
	return result;
}

string DuckLakeMetadataManager::InsertValuesSql(const string &table_name, const vector<string> &values) {
	return InsertValuesIntoSql("{METADATA_CATALOG}." + table_name, values);
}

string DuckLakeMetadataManager::InsertValuesIntoSql(const string &qualified_table_name, const vector<string> &values) {
	auto insert_prefix = "INSERT INTO " + qualified_table_name + " VALUES ";
	return ChunkValuesStatements(values, [&](const string &tuples) { return insert_prefix + tuples + ";"; });
}

string DuckLakeMetadataManager::WriteNewTables(const vector<DuckLakeTableInfo> &new_tables,
                                               const vector<DuckLakePath> &resolved_paths, bool row_visibility,
                                               const DuckLakeBranchChain &chain) {
	if (new_tables.empty()) {
		return {};
	}
	if (resolved_paths.size() != new_tables.size()) {
		throw InternalException("WriteNewTables: resolved_paths size mismatch");
	}

	vector<string> table_values;
	vector<string> column_values;
	vector<string> column_counter_values;
	auto branch_id = chain.BranchId();
	for (idx_t i = 0; i < new_tables.size(); ++i) {
		auto &table = new_tables[i];
		auto &path = resolved_paths[i];
		table_values.push_back(StringUtil::Format("(%d, '%s', {SNAPSHOT_ID}, %s%d, %s, %s, %s%s)", table.id.index,
		                                          table.uuid, row_visibility ? "" : "NULL, ", table.schema_id.index,
		                                          SQLString(table.name.GetIdentifierName()), SQLString(path.path),
		                                          DuckLakeUtil::BoolLiteral(path.path_is_relative),
		                                          row_visibility ? StringUtil::Format(", %d", branch_id) : ""));
		for (auto &column : table.columns) {
			ColumnToSQLRecursive(column, table.id, optional_idx(), "NULL", row_visibility, branch_id, column_values);
		}
		if (row_visibility && table.next_column_id.IsValid()) {
			// a table that gets its id in this commit gets its row of the column id counter
			column_counter_values.push_back(
			    StringUtil::Format("(%d, %d)", table.id.index, table.next_column_id.GetIndex()));
		}
	}
	string table_name = "ducklake_table";
	if (row_visibility) {
		table_name +=
		    " (table_id, table_uuid, begin_snapshot, schema_id, table_name, path, path_is_relative, branch_id)";
	}
	return InsertValuesSql(table_name, table_values) +
	       InsertValuesSql(ColumnInsertColumns(row_visibility), column_values) +
	       InsertValuesSql("ducklake_column_id_counter (table_id, next_column_id)", column_counter_values);
}

Identifier DuckLakeMetadataManager::GetInlinedTableQueries(DuckLakeSnapshot commit_snapshot,
                                                           const DuckLakeTableInfo &table,
                                                           vector<string> &inlined_tables,
                                                           string &inlined_table_queries) {
	auto inlined_table_name =
	    InlinedTableNameFor(table.id.index, commit_snapshot.schema_version, commit_snapshot.branch_id);
	inlined_tables.push_back(
	    InlinedTableRegistrationTuple(table.id.index, inlined_table_name, commit_snapshot.schema_version,
	                                  transaction.GetCatalog().SupportsRowVisibility(), commit_snapshot.branch_id));
	if (!inlined_table_queries.empty()) {
		inlined_table_queries += "\n";
	}
	inlined_table_queries += GetInlinedTableQuery(table, inlined_table_name);
	insert_inlined_table_name_cache[table.id.index] = inlined_table_name;
	return inlined_table_name;
}

string DuckLakeMetadataManager::WriteNewInlinedTables(ClientContext &context, DuckLakeSnapshot commit_snapshot,
                                                      const vector<DuckLakeTableInfo> &new_tables,
                                                      const set<TableIndex> &replaced_tables) {
	auto &catalog = transaction.GetCatalog();
	vector<string> inlined_tables;
	string inlined_table_queries;
	string drop_queries;
	for (auto &table : new_tables) {
		if (catalog.DataInliningRowLimit(context, {table.schema_id, table.id}) == 0 || IsTransactionLocal(table.id)) {
			// not inlining for this table or inlining is for a table on this transaction, hence handled there - skip it
			continue;
		}
		// If columns are empty (e.g., for renamed tables), fetch them from the catalog
		const DuckLakeTableInfo *table_ptr = &table;
		DuckLakeTableInfo table_with_columns;
		if (table.columns.empty()) {
			// LCOV_EXCL_START
			auto current_snapshot = transaction.GetSnapshot();
			auto table_entry = catalog.GetEntryById(transaction, current_snapshot, table.id);
			if (table_entry) {
				auto &tbl = table_entry->Cast<DuckLakeTableEntry>();
				table_with_columns = table;
				table_with_columns.columns = tbl.GetTableColumns();
				table_ptr = &table_with_columns;
				// LCOV_EXCL_STOP
			}
		}
		// the rows of these tables are written to files, see GetInliningLimit
		if (!CanInlineColumns(table_ptr->columns)) {
			continue;
		}
		GetInlinedTableQueries(commit_snapshot, *table_ptr, inlined_tables, inlined_table_queries);
		if (replaced_tables.count(table.id) && DroppedTablesStayReadable()) {
			auto replaced_entry = catalog.GetEntryById(transaction, transaction.GetSnapshot(), table.id);
			if (replaced_entry) {
				drop_queries += DropInlinedTableIfEmpty(table.id, replaced_entry->Cast<DuckLakeTableEntry>());
			}
		}
	}
	return InsertValuesSql("ducklake_inlined_data_tables", inlined_tables) + inlined_table_queries + drop_queries;
}

string DuckLakeMetadataManager::InlinedTableHasRowsQuery(const Identifier &table_name) {
	return StringUtil::Format("SELECT 1 FROM {METADATA_CATALOG}.%s LIMIT 1;", table_name);
}

string DuckLakeMetadataManager::DropInlinedTableSql(idx_t table_id, idx_t schema_version, const Identifier &table_name,
                                                    bool row_visibility) {
	return StringUtil::Format(
	    "DELETE FROM {METADATA_CATALOG}.ducklake_inlined_data_tables WHERE table_id=%d AND schema_version=%d%s;\n"
	    "DROP TABLE IF EXISTS {METADATA_CATALOG}.%s;\n",
	    table_id, schema_version, BirthChainFilter(row_visibility, DuckLakeBranchChain::Main(), ""), table_name);
}

string DuckLakeMetadataManager::DropInlinedTableIfEmpty(TableIndex table_id, const DuckLakeTableEntry &table) {
	auto &inlined_tables = table.GetInlinedDataTables();
	if (inlined_tables.empty()) {
		return string();
	}
	auto &current = *std::max_element(inlined_tables.begin(), inlined_tables.end(),
	                                  [](const DuckLakeInlinedTableInfo &a, const DuckLakeInlinedTableInfo &b) {
		                                  return a.schema_version < b.schema_version;
	                                  });
	// the batch of a flush still writes to the table it flushes
	if (transaction.InlinedTableFlushed(current.table_name)) {
		return string();
	}
	auto query = InlinedTableHasRowsQuery(current.table_name);
	auto result = Query(query);
	result->ThrowIfError("Failed to check emptiness of an inlined data table in DuckLake: ");
	if (result->begin() != result->end()) {
		return string();
	}
	// readers of older schema versions skip dropped inlined tables, so the cached versions stay valid
	return DropInlinedTableSql(table_id.index, current.schema_version, current.table_name,
	                           transaction.GetCatalog().SupportsRowVisibility());
}

string DuckLakeMetadataManager::WriteNewMacros(const vector<DuckLakeMacroInfo> &new_macros, bool row_visibility) {
	string batch_query;
	for (auto &macro : new_macros) {
		// Insert in the macro table
		if (row_visibility) {
			batch_query += StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_macro (schema_id, macro_id, macro_name, begin_snapshot, branch_id)
VALUES (%llu, %llu, %s, {SNAPSHOT_ID}, {BRANCH_ID});
)",
			                                  macro.schema_id.index, macro.macro_id.index,
			                                  SQLString(macro.macro_name.GetIdentifierName()));
		} else {
			batch_query += StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_macro values(%llu,%llu,%s,{SNAPSHOT_ID}, NULL);
)",
			                                  macro.schema_id.index, macro.macro_id.index,
			                                  SQLString(macro.macro_name.GetIdentifierName()));
		}
		// Insert in the implementation table
		for (idx_t impl_id = 0; impl_id < macro.implementations.size(); ++impl_id) {
			auto &impl = macro.implementations[impl_id];
			batch_query += StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_macro_impl values(%llu,%llu,%s,%s,%s);
)",
			                                  macro.macro_id.index, impl_id, SQLString(impl.dialect),
			                                  SQLString(impl.sql), SQLString(impl.type));

			for (idx_t param_id = 0; param_id < impl.parameters.size(); ++param_id) {
				// Insert in the parameter table
				auto &param = impl.parameters[param_id];
				batch_query += StringUtil::Format(
				    R"(
INSERT INTO {METADATA_CATALOG}.ducklake_macro_parameters values(%llu,%llu,%llu,%s,%s,%s,%s);
)",
				    macro.macro_id.index, impl_id, param_id, SQLString(param.parameter_name.GetIdentifierName()),
				    SQLString(param.parameter_type), SQLString(param.default_value.ToString()),
				    SQLString(param.default_value_type));
			}
		}
	}
	return batch_query;
}

string DuckLakeMetadataManager::WriteColumnIdPairs(const map<TableIndex, set<FieldIndex>> &columns) {
	vector<string> pairs;
	for (auto &table_entry : columns) {
		for (auto &field_index : table_entry.second) {
			pairs.push_back(StringUtil::Format("(%d, %d)", table_entry.first.index, field_index.index));
		}
	}
	return StringUtil::Join(pairs, ", ");
}

//! Rewrites the bounds of the files below next_file_id that match file_filter, and of the tables holding such a file
static string RewriteColumnStatsBoundsSql(const map<TableIndex, set<FieldIndex>> &columns, const string &bounds,
                                          idx_t next_file_id, const DuckLakeBranchChain &chain,
                                          const string &file_filter = string()) {
	auto column_pairs = DuckLakeMetadataManager::WriteColumnIdPairs(columns);
	if (column_pairs.empty()) {
		return string();
	}
	if (chain.OnBranch()) {
		// the bounds of a file are one row for every lineage that reads it
		// LCOV_EXCL_START
		DuckLakeCatalog::ThrowUnsupportedOnBranch("type changes that rewrite file statistics");
		// LCOV_EXCL_STOP
	}
	string file_condition;
	string table_condition;
	if (!file_filter.empty()) {
		auto files = StringUtil::Format("FROM {METADATA_CATALOG}.ducklake_data_file WHERE %s", file_filter);
		file_condition = StringUtil::Format(" AND data_file_id IN (SELECT data_file_id %s)", files);
		table_condition = StringUtil::Format(" AND table_id IN (SELECT table_id %s)", files);
	}
	return StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_file_column_stats SET %s "
	                          "WHERE (table_id, column_id) IN (%s) AND data_file_id < %d%s;",
	                          bounds, column_pairs, next_file_id, file_condition) +
	       StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_table_column_stats SET %s "
	                          "WHERE (table_id, column_id) IN (%s)%s;",
	                          bounds, column_pairs, table_condition);
}

string DuckLakeMetadataManager::WriteFloatWidenedStats(const map<TableIndex, set<FieldIndex>> &widened_columns,
                                                       const map<TableIndex, set<FieldIndex>> &cleared_columns,
                                                       idx_t next_file_id, const DuckLakeBranchChain &chain) {
	string widened_bounds;
	for (auto bound : {"min_value", "max_value"}) {
		widened_bounds += widened_bounds.empty() ? "" : ", ";
		widened_bounds +=
		    StringUtil::Format("%s = CAST(CAST(CAST(%s AS REAL) AS DOUBLE PRECISION) AS VARCHAR)", bound, bound);
	}
	return RewriteColumnStatsBoundsSql(widened_columns, widened_bounds, next_file_id, chain) +
	       RewriteColumnStatsBoundsSql(cleared_columns, "min_value = NULL, max_value = NULL", next_file_id, chain);
}

string DuckLakeMetadataManager::WriteRefinedTimestampStats(const map<TableIndex, set<FieldIndex>> &refined_columns,
                                                           idx_t next_file_id, const DuckLakeBranchChain &chain) {
	return RewriteColumnStatsBoundsSql(refined_columns, "min_value = NULL, max_value = NULL", next_file_id, chain,
	                                   "mapping_id IS NOT NULL");
}

//! Ends the live rows of a kind the dropped columns own, inline in 1.x and in the row companion from 2.0 on
static string EndDroppedColumnRows(const DuckLakeBranchChain &chain,
                                   const vector<DuckLakeDroppedColumn> &dropped_columns, const string &kind,
                                   bool row_visibility) {
	if (dropped_columns.empty()) {
		return {};
	}
	// the columns are named in a CTE, a VALUES list in a FROM clause is not portable to SQLite
	auto values = StringUtil::Join(dropped_columns, dropped_columns.size(), ", ", [](const DuckLakeDroppedColumn &col) {
		return StringUtil::Format("(%d, %d)", col.table_id.index, col.field_id.index);
	});
	auto dropped_cte = StringUtil::Format("\nWITH dropped_cols(tid, cid) AS (\nVALUES %s\n)\n", values);
	if (row_visibility) {
		string filter = "EXISTS (SELECT 1 FROM dropped_cols "
		                "WHERE dropped_cols.tid = t.table_id AND dropped_cols.cid = t.column_id)";
		return dropped_cte + DuckLakeMetadataManager::EndRows(chain, kind, filter);
	}
	return dropped_cte + StringUtil::Format(R"(UPDATE {METADATA_CATALOG}.%s
SET end_snapshot = {SNAPSHOT_ID}
FROM dropped_cols
WHERE table_id=tid AND column_id=cid AND end_snapshot IS NULL
;)",
	                                        DuckLakeMetadataManager::RowTableName(kind));
}

string DuckLakeMetadataManager::WriteDroppedColumns(const vector<DuckLakeDroppedColumn> &dropped_columns,
                                                    bool row_visibility, const DuckLakeBranchChain &chain) {
	return EndDroppedColumnRows(chain, dropped_columns, "column", row_visibility);
}

string DuckLakeMetadataManager::WriteExpiredColumnTags(const vector<DuckLakeDroppedColumn> &dropped_columns,
                                                       bool row_visibility, const DuckLakeBranchChain &chain) {
	return EndDroppedColumnRows(chain, dropped_columns, "column_tag", row_visibility);
}

static string InsertColumnsSql(const vector<DuckLakeNewColumn> &new_columns, const string &end_snapshot,
                               bool row_visibility, idx_t branch_id) {
	if (new_columns.empty()) {
		return {};
	}
	vector<string> column_values;
	for (auto &new_col : new_columns) {
		ColumnToSQLRecursive(new_col.column_info, new_col.table_id, new_col.parent_idx, end_snapshot, row_visibility,
		                     branch_id, column_values);
	}
	return DuckLakeMetadataManager::InsertValuesSql(ColumnInsertColumns(row_visibility), column_values);
}

string DuckLakeMetadataManager::WriteNewColumns(const vector<DuckLakeNewColumn> &new_columns, bool row_visibility,
                                                const DuckLakeBranchChain &chain) {
	return InsertColumnsSql(new_columns, "NULL", row_visibility, chain.BranchId());
}

string DuckLakeMetadataManager::WriteDroppedNewColumns(const vector<DuckLakeNewColumn> &columns, bool row_visibility,
                                                       const DuckLakeBranchChain &chain) {
	auto rows = InsertColumnsSql(columns, "{SNAPSHOT_ID}", row_visibility, chain.BranchId());
	if (!row_visibility) {
		return rows;
	}
	// the row and its end share the snapshot, so the column is never visible while its field id stays taken
	vector<string> ends;
	for (auto &column : columns) {
		ColumnEndsRecursive(column.column_info, column.table_id, chain.BranchId(), ends);
	}
	return rows + InsertValuesSql("ducklake_column_visibility (branch_id, table_id, column_id, row_branch_id, "
	                              "row_snapshot, end_snapshot)",
	                              ends);
}

string DuckLakeMetadataManager::WriteNewViews(const vector<DuckLakeViewInfo> &new_views, bool row_visibility,
                                              const DuckLakeBranchChain &chain) {
	vector<string> view_values;
	for (auto &view : new_views) {
		view_values.push_back(StringUtil::Format(
		    "(%d, '%s', {SNAPSHOT_ID}, %s%d, %s, %s, %s, %s%s)", view.id.index, view.uuid,
		    row_visibility ? "" : "NULL, ", view.schema_id.index, SQLString(view.name.GetIdentifierName()),
		    SQLString(view.dialect), SQLString(view.sql), SQLString(DuckLakeUtil::ToQuotedList(view.column_aliases)),
		    row_visibility ? StringUtil::Format(", %d", chain.BranchId()) : ""));
	}
	string table_name = "ducklake_view";
	if (row_visibility) {
		table_name +=
		    " (view_id, view_uuid, begin_snapshot, schema_id, view_name, dialect, sql, column_aliases, branch_id)";
	}
	return InsertValuesSql(table_name, view_values);
}

static unique_ptr<SQLStatement> InlinedDataInsert(ClientContext &context, DuckLakeTransaction &transaction,
                                                  const DuckLakeSnapshot &snapshot,
                                                  const DuckLakeInlinedDataInfo &entry, const Identifier &table_name) {
	auto &metadata_manager = transaction.GetMetadataManager();
	auto &catalog = transaction.GetCatalog();
	auto &data = *entry.data->data;
	auto types = data.Types();
	types.push_back(LogicalType::BIGINT);
	auto input = make_uniq<ColumnDataCollection>(context, types);
	DataChunk input_chunk;
	input_chunk.Initialize(context, types);
	idx_t row_offset = 0;
	idx_t next_row_id = entry.row_id_start;
	for (auto &chunk : data.Chunks()) {
		input_chunk.Reset();
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			input_chunk.data[c].Reference(chunk.data[c]);
		}
		{
			auto writer = FlatVector::Writer<int64_t>(input_chunk.data.back(), chunk.size());
			for (idx_t r = 0; r < chunk.size(); r++) {
				auto row_id = entry.data->GetOutputRowId(row_offset++);
				if (DuckLakeConstants::IsTransactionLocalRowId(row_id)) {
					row_id = NumericCast<int64_t>(next_row_id++);
				}
				writer.WriteValue(row_id);
			}
		}
		input_chunk.CheckCardinality(chunk.size());
		input->Append(input_chunk);
	}

	bool row_visibility = catalog.SupportsRowVisibility();
	vector<string> projections {"col" + to_string(types.size()), to_string(snapshot.snapshot_id)};
	if (!row_visibility) {
		projections.push_back("NULL");
	}
	for (idx_t c = 0; c < data.ColumnCount(); c++) {
		projections.push_back(
		    DuckLakeUtil::InlinedStorageExpression(metadata_manager, "col" + to_string(c + 1), data.Types()[c]));
	}
	if (row_visibility) {
		projections.push_back(to_string(snapshot.branch_id));
	}
	auto select = make_uniq<SelectNode>();
	select->select_list = Parser::GetBuiltinParser().ParseExpressionList(StringUtil::Join(projections, ", "));
	select->from_table = make_uniq<ColumnDataRef>(std::move(input));
	select->from_table->alias = "inlined_data";
	auto statement = make_uniq<InsertStatement>();
	statement->node->SetQualifiedName(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(), table_name);
	statement->node->select_statement = make_uniq<SelectStatement>();
	statement->node->select_statement->node = std::move(select);
	// describe the statement for query logs without its rows
	statement->query =
	    StringUtil::Format("INSERT INTO %s.%s.%s SELECT %s FROM inlined_data /* %d rows */",
	                       SQLQuotedIdentifier::ToString(catalog.MetadataDatabaseName()),
	                       SQLQuotedIdentifier::ToString(catalog.MetadataSchemaName()),
	                       SQLIdentifier::ToString(table_name), StringUtil::Join(projections, ", "), data.Count());
	return std::move(statement);
}

Identifier DuckLakeMetadataManager::InlinedTableForNewRows(DuckLakeSnapshot &commit_snapshot, TableIndex table_id,
                                                           const DuckLakeTableSchemaVersions &schema_versions,
                                                           optional_ptr<const DuckLakeTableInfo> new_inlined_table,
                                                           const vector<DuckLakeTableInfo> &new_tables,
                                                           bool schema_changes, bool raises_schema_version,
                                                           bool &new_schema_version, string &batch_query) {
	Identifier inlined_table_name;
	auto it = insert_inlined_table_name_cache.find(table_id.index);
	if (it != insert_inlined_table_name_cache.end()) {
		inlined_table_name = it->second;
	}
	if (inlined_table_name.empty() && !new_inlined_table) {
		auto query = LatestInlinedTableQuery(table_id.index, transaction.GetCatalog().SupportsRowVisibility(),
		                                     commit_snapshot.branch_id) +
		             ";";
		auto result = Query(commit_snapshot, query);
		result->ThrowIfError("Failed to get the latest inlined data table from DuckLake: ");
		for (auto &row : *result) {
			if (!DuckLakeTableEntry::IsCurrentInlinedDataTable(row.GetValue<idx_t>(1), schema_versions.last_change)) {
				continue;
			}
			inlined_table_name = row.GetValue<Identifier>(0);
			if (transaction.GetCatalog().SupportsRowVisibility()) {
				// the name of a table of a branch carries the branch and the number of its registration
				VerifyInlinedTableName(inlined_table_name, table_id, commit_snapshot.branch_id, row.GetValue<idx_t>(1));
			}
			insert_inlined_table_name_cache[table_id.index] = inlined_table_name;
		}
	}

	if (inlined_table_name.empty()) {
		// no inlined table yet - create a new one
		DuckLakeTableInfo table_info;
		if (new_inlined_table) {
			table_info = *new_inlined_table;
		} else {
			auto current_snapshot = transaction.GetSnapshot();
			auto table_entry = transaction.GetCatalog().GetEntryById(transaction, current_snapshot, table_id);
			if (table_entry) {
				auto &table = table_entry->Cast<DuckLakeTableEntry>();
				table_info = table.GetTableInfo();
				table_info.columns = table.GetTableColumns();
			} else {
				// We try from our added tables
				// LCOV_EXCL_START
				bool found = false;
				for (auto &new_table : new_tables) {
					if (new_table.id == table_id) {
						table_info = new_table;
						found = true;
					}
				}
				if (!found) {
					// LCOV_EXCL_STOP
					throw InternalException("Writing inlined data for a table that cannot be found in the catalog");
				}
			}
		}
		// write the new inlined table
		vector<string> inlined_tables;
		string inlined_table_queries;
		optional_idx registered_version;
		if (schema_versions.ChangedSinceCreation()) {
			// the schema_versions row of the last change gives the columns of the new inlined table
			registered_version = schema_versions.last_change;
		} else if (schema_changes) {
			// a version of its own would raise the version of this commit above its other inlined tables
			registered_version = schema_versions.creation;
		}
		if (raises_schema_version && !new_inlined_table && (!registered_version.IsValid() || !new_schema_version)) {
			commit_snapshot.schema_version++;
			new_schema_version = true;
		}
		auto inlined_table_snapshot = commit_snapshot;
		if (registered_version.IsValid()) {
			inlined_table_snapshot.schema_version = registered_version.GetIndex();
		}
		inlined_table_name =
		    GetInlinedTableQueries(inlined_table_snapshot, table_info, inlined_tables, inlined_table_queries);
		batch_query += InsertValuesSql("ducklake_inlined_data_tables", inlined_tables);
		batch_query += inlined_table_queries;
	}
	return inlined_table_name;
}

Identifier DuckLakeMetadataManager::MergedInlinedTarget(DuckLakeSnapshot &commit_snapshot, TableIndex table_id,
                                                        idx_t first_snapshot, string &batch_query) {
	// the versions are read in the attempt, main can have renamed the table since the transaction began
	auto schema_versions = GetTableSchemaVersions(table_id, commit_snapshot);
	// the replayed commits of the branch raised the schema version, a merge raises none of its own
	bool new_schema_version = true;
	// as in a commit with schema changes, a new inlined table registers at a version row of its table
	string new_table;
	auto target = InlinedTableForNewRows(commit_snapshot, table_id, schema_versions, nullptr,
	                                     vector<DuckLakeTableInfo>(), true, false, new_schema_version, new_table);
	// a branch reads the tables registered up to its fork, which can be any of the replayed snapshots
	batch_query += DuckLakeUtil::ReplacePlaceholders(new_table, {{"{SNAPSHOT_ID}", to_string(first_snapshot)}});
	return target;
}

string DuckLakeMetadataManager::WriteNewInlinedData(ClientContext &context, DuckLakeSnapshot &commit_snapshot,
                                                    const vector<DuckLakeInlinedDataInfo> &new_data,
                                                    const vector<DuckLakeTableInfo> &new_tables,
                                                    const vector<DuckLakeTableInfo> &new_inlined_data_tables_result,
                                                    vector<unique_ptr<SQLStatement>> &inlined_inserts) {
	string batch_query;
	if (new_data.empty()) {
		return batch_query;
	}

	auto schema_changes = transaction.SchemaChangesMade();
	// a commit with schema changes already has a new schema version
	bool new_schema_version = schema_changes;
	for (auto &entry : new_data) {
		optional_ptr<const DuckLakeTableInfo> new_inlined_table;
		for (auto &inlined_table : new_inlined_data_tables_result) {
			if (inlined_table.id == entry.table_id) {
				new_inlined_table = &inlined_table;
				break;
			}
		}
		DuckLakeTableSchemaVersions schema_versions;
		if (!new_inlined_table) {
			schema_versions = transaction.GetCatalog().GetTableSchemaVersions(transaction, entry.table_id);
		}
		auto inlined_table_name =
		    InlinedTableForNewRows(commit_snapshot, entry.table_id, schema_versions, new_inlined_table, new_tables,
		                           schema_changes, true, new_schema_version, batch_query);

		bool needs_encoding = false;
		for (auto &type : entry.data->data->Types()) {
			needs_encoding |= DuckLakeUtil::GetInlinedStorageType(*this, type) != type;
		}
		if (needs_encoding || InsertsInlinedRowsAfterBatch(entry.data->data->Count())) {
			inlined_inserts.push_back(
			    InlinedDataInsert(context, transaction, commit_snapshot, entry, inlined_table_name));
			continue;
		}
		const bool has_preserved_row_ids = entry.data->HasPreservedRowIds();
		auto cells_per_row = DuckLakeUtil::InlinedDataToSQL(context, transaction, *entry.data->data);
		batch_query +=
		    FormatInlinedDataInsert(inlined_table_name, entry.row_id_start, has_preserved_row_ids,
		                            has_preserved_row_ids ? &entry.data->row_ids : nullptr, cells_per_row,
		                            transaction.GetCatalog().SupportsRowVisibility(), commit_snapshot.branch_id);
	}
	return batch_query;
}

//! Parsing a statement takes memory proportional to its length, so large VALUES lists are split over statements
string DuckLakeMetadataManager::FormatInlinedDataInsert(const Identifier &inlined_table_name, idx_t row_id_start,
                                                        bool has_preserved_row_ids, const vector<int64_t> *row_ids,
                                                        const vector<string> &cells_per_row, bool row_visibility,
                                                        idx_t branch_id) {
	if (cells_per_row.empty()) {
		return string();
	}
	idx_t row_id = row_id_start;
	vector<string> tuples;
	tuples.reserve(cells_per_row.size());
	for (idx_t i = 0; i < cells_per_row.size(); i++) {
		int64_t emit_rid;
		if (has_preserved_row_ids) {
			int64_t staged_rid = (*row_ids)[i];
			emit_rid =
			    DuckLakeConstants::IsTransactionLocalRowId(staged_rid) ? static_cast<int64_t>(row_id++) : staged_rid;
		} else {
			emit_rid = static_cast<int64_t>(row_id++);
		}
		// the birth branch follows the cells from 2.0 on, the NULL end precedes them before
		if (row_visibility) {
			tuples.push_back(
			    StringUtil::Format("(%lld, {SNAPSHOT_ID}, %s, %d)", emit_rid, cells_per_row[i], branch_id));
		} else {
			tuples.push_back(StringUtil::Format("(%lld, {SNAPSHOT_ID}, NULL, %s)", emit_rid, cells_per_row[i]));
		}
	}
	return InsertValuesSql(SQLIdentifier::ToString(inlined_table_name), tuples);
}

//! Ends the latest version each deleted row id has on the branch of the commit before it, with no companion probe since
//! the callers list a row id for the payload that holds its live version
static string EndDeletedInlinedRows(const DuckLakeMetadataManager::RowVisibilityKind &kind,
                                    const DuckLakeInlinedColNames &col_names) {
	auto payload = DuckLakeMetadataManager::RowTableName(kind);
	return StringUtil::Format(R"(INSERT INTO {METADATA_CATALOG}.ducklake_%s_visibility
    (branch_id, %s, row_branch_id, row_snapshot, end_snapshot)
SELECT {BRANCH_ID}, %s, t.%s, t.%s, {SNAPSHOT_ID}
FROM {METADATA_CATALOG}.%s t
JOIN (
    SELECT v.%s AS live_row_id, MAX(v.%s) AS live_snapshot
    FROM {METADATA_CATALOG}.%s v
    WHERE v.%s IN (SELECT deleted_row_id FROM deleted_row_list) AND v.%s = {BRANCH_ID} AND v.%s < {SNAPSHOT_ID}
    GROUP BY v.%s
) live ON live.live_row_id = t.%s AND live.live_snapshot = t.%s
WHERE t.%s = {BRANCH_ID};
)",
	                          kind.kind, StringUtil::Join(kind.key_columns, ", "), KeyValues(kind, "t"),
	                          kind.branch_column, kind.begin_column, payload, col_names.row_id, kind.begin_column,
	                          payload, col_names.row_id, kind.branch_column, kind.begin_column, col_names.row_id,
	                          col_names.row_id, kind.begin_column, kind.branch_column);
}

string DuckLakeMetadataManager::WriteNewInlinedDeletes(const vector<DuckLakeDeletedInlinedDataInfo> &new_deletes,
                                                       const DuckLakeInlinedColNames &col_names, bool row_visibility) {
	string batch_queries;
	if (new_deletes.empty()) {
		return batch_queries;
	}
	for (auto &entry : new_deletes) {
		// get a list of all deleted row-ids for this table
		vector<string> row_ids;
		row_ids.reserve(entry.deleted_row_ids.size());
		for (auto &deleted_id : entry.deleted_row_ids) {
			row_ids.push_back(StringUtil::Format("(%d)", deleted_id));
		}
		batch_queries += ChunkValuesStatements(row_ids, [&](const string &row_id_list) {
			auto deleted_rows =
			    StringUtil::Format("\nWITH deleted_row_list(deleted_row_id) AS (\nVALUES %s\n)\n", row_id_list);
			if (row_visibility) {
				return deleted_rows + EndDeletedInlinedRows(InlinedRowKind(entry.table_name, col_names), col_names);
			}
			// the live version of each row id ends in place
			return deleted_rows + StringUtil::Format(R"(UPDATE {METADATA_CATALOG}.%s
SET %s = {SNAPSHOT_ID}
FROM deleted_row_list
WHERE %s=deleted_row_id AND %s IS NULL AND %s != {SNAPSHOT_ID};
)",
			                                         entry.table_name, col_names.end_snapshot, col_names.row_id,
			                                         col_names.end_snapshot, col_names.begin_snapshot);
		});
	}
	return batch_queries;
}

Identifier DuckLakeMetadataManager::InlinedFileDeletionTableName(TableIndex table_id) {
	return Identifier(StringUtil::Format("%s%d", INLINED_DELETION_TABLE_PREFIX, table_id.index));
}

string DuckLakeMetadataManager::InlinedDeletionView(bool branch_aware, const DuckLakeBranchChain &chain,
                                                    const string &alias, const string &read_snapshot) {
	if (!branch_aware) {
		// the deletion rows before 2.0 carry no branch, every row at or below the snapshot applies
		return StringUtil::Format("%sbegin_snapshot <= %s", alias.empty() ? "" : alias + ".", read_snapshot);
	}
	return ChainView(chain, alias, "begin_snapshot", read_snapshot);
}

string DuckLakeMetadataManager::InlinedDeletionView(const string &alias, const string &read_snapshot) const {
	auto &catalog = transaction.GetCatalog();
	return InlinedDeletionView(catalog.SupportsRowVisibility(), catalog.AttachedChain(), alias, read_snapshot);
}

string
DuckLakeMetadataManager::WriteNewInlinedFileDeletesSql(const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes,
                                                       bool &created_new_table, bool row_visibility, idx_t branch_id) {
	created_new_table = false;
	string batch_queries;
	if (new_deletes.empty()) {
		return batch_queries;
	}
	auto branch_column = row_visibility ? ", branch_id BIGINT DEFAULT 0" : "";
	auto branch_value = row_visibility ? ", " + to_string(branch_id) : string();
	set<idx_t> created_tables;
	for (auto &entry : new_deletes) {
		auto table_name = InlinedFileDeletionTableName(entry.table_id);
		if (created_tables.insert(entry.table_id.index).second) {
			batch_queries += StringUtil::Format("CREATE TABLE IF NOT EXISTS {METADATA_CATALOG}.%s"
			                                    "(file_id BIGINT, row_id BIGINT, begin_snapshot BIGINT%s);\n",
			                                    table_name, branch_column);
			created_new_table = true;
		}
		vector<string> tuples;
		for (auto &file_entry : entry.file_deletions.file_deletes) {
			auto file_id = file_entry.first;
			for (auto &row_id : file_entry.second) {
				tuples.push_back(StringUtil::Format("(%d, %d, {SNAPSHOT_ID}%s)", file_id, row_id, branch_value));
			}
		}
		for (auto &rehomed : entry.rehomed_deletions) {
			// the end of another branch on a flushed row, dated in that branch's numbering and keyed to it
			tuples.push_back(StringUtil::Format("(%d, %d, %d, %d)", rehomed.file_id.index, rehomed.position,
			                                    rehomed.snapshot_id, rehomed.branch_id));
		}
		batch_queries += InsertValuesSql(SQLIdentifier::ToString(table_name), tuples);
	}
	return batch_queries;
}

string DuckLakeMetadataManager::WriteNewInlinedFileDeletesSqlBatch(
    const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes) {
	bool created_new_table = false;
	auto &catalog = transaction.GetCatalog();
	auto batch_queries = WriteNewInlinedFileDeletesSql(new_deletes, created_new_table, catalog.SupportsRowVisibility(),
	                                                   catalog.AttachedBranchId());
	if (created_new_table) {
		// We create a table here, flag we need to clear our cache at commit
		MarkPendingCacheClear();
	}
	return batch_queries;
}

void DuckLakeMetadataManager::ClearInlinedTableCaches() {
	insert_inlined_table_name_cache.clear();
	committed_inlined_deletion_tables.reset();
	lock_guard<mutex> guard(delete_inlined_table_cache_lock);
	delete_inlined_table_cache.clear();
}

map<idx_t, DuckLakeOverwrittenDeleteFile> DuckLakeMetadataManager::GetDeleteFiles(DuckLakeTableEntry &table,
                                                                                  DuckLakeSnapshot snapshot,
                                                                                  const set<idx_t> &data_file_ids) {
	map<idx_t, DuckLakeOverwrittenDeleteFile> result;
	if (data_file_ids.empty()) {
		return result;
	}
	if (transaction.GetCatalog().OnBranch()) {
		// a branch has the delete file that its file list chose, with the branch and the begin of that file
		set<idx_t> unlisted_files = data_file_ids;
		for (auto &file_entry : GetFilesForTable(table, snapshot, nullptr, false)) {
			// a data file whose rows an ancestor deleted inline has an entry without a delete file
			bool has_deletes = file_entry.delete_file_id.IsValid() || !file_entry.inherited_inlined_deletions.empty();
			if (unlisted_files.erase(file_entry.file_id.index) == 0 || !has_deletes) {
				continue;
			}
			result[file_entry.file_id.index] = CommittedDeleteFile(file_entry);
		}
		if (unlisted_files.empty()) {
			return result;
		}
		// the id counter is read ahead of the rows, so a file that gets its row in between counts as not reached
		auto id_counter = ParseIdCounter(*Query(ReadIdCounterSql()));
		// a data file that the list does not hold is foreign if the catalog has it for another table
		auto other_tables = Query(
		    StringUtil::Format("SELECT data_file_id FROM {METADATA_CATALOG}.ducklake_data_file WHERE data_file_id "
		                       "IN (%s) AND table_id <> %d",
		                       GenerateIDList(unlisted_files), table.GetTableId().index));
		other_tables->ThrowIfError("Failed to get the data files of other tables from DuckLake: ");
		for (auto &row : *other_tables) {
			result[row.GetValue<idx_t>(0)].foreign_data_file = true;
		}
		// so is an id that the id counter had not reached, a file that a merge of files removed is below it
		for (auto data_file_id : unlisted_files) {
			if (data_file_id >= id_counter.next_file_id) {
				result[data_file_id].foreign_data_file = true;
			}
		}
		// a data file of the table that the chain ended at or before the snapshot has left the table
		auto ended_files =
		    Query(snapshot, StringUtil::Format("SELECT data_file_id FROM %s data WHERE data_file_id IN (%s) AND "
		                                       "end_snapshot <= {SNAPSHOT_ID}",
		                                       DataFiles(table.GetTableId()), GenerateIDList(unlisted_files)));
		ended_files->ThrowIfError("Failed to get the ended data files of the table from DuckLake: ");
		for (auto &row : *ended_files) {
			result[row.GetValue<idx_t>(0)].ended_data_file = true;
		}
		return result;
	}
	auto query = StringUtil::Format(R"(
SELECT del.data_file_id, del.delete_file_id, %s
FROM %s del
WHERE del.table_id=%d AND del.data_file_id IN (%s) AND {SNAPSHOT_ID} >= del.begin_snapshot
  AND ({SNAPSHOT_ID} < del.end_snapshot OR del.end_snapshot IS NULL))",
	                                GetDeleteFileSelectList("del"), DeleteFiles(table.GetTableId()),
	                                table.GetTableId().index, GenerateIDList(data_file_ids));
	auto query_result = Query(snapshot, query);
	query_result->ThrowIfError("Failed to get the delete files of the data files from DuckLake: ");
	for (auto &row : *query_result) {
		idx_t col_idx = 2;
		DuckLakeOverwrittenDeleteFile delete_file;
		delete_file.delete_file_id = DataFileIndex(row.GetValue<idx_t>(1));
		delete_file.path = ReadDeleteFile(table, row, col_idx, IsEncrypted()).path;
		result[row.GetValue<idx_t>(0)] = std::move(delete_file);
	}
	return result;
}

void DuckLakeMetadataManager::ReadFilePartitions(TableIndex table_id, DuckLakeSnapshot snapshot,
                                                 vector<DuckLakeFileListEntry> &files) {
	if (files.empty()) {
		return;
	}
	unordered_map<idx_t, idx_t> file_positions;
	for (idx_t i = 0; i < files.size(); i++) {
		file_positions[files[i].file_id.index] = i;
	}
	auto query = StringUtil::Format(R"(
SELECT data.data_file_id, data.partition_id, value.partition_key_index, value.partition_value
FROM %s data
JOIN {METADATA_CATALOG}.ducklake_file_partition_value value
  ON value.data_file_id = data.data_file_id AND value.table_id = data.table_id
WHERE data.table_id=%d AND {SNAPSHOT_ID} >= data.begin_snapshot
  AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL)
ORDER BY data.data_file_id, value.partition_key_index)",
	                                DataFiles(table_id), table_id.index);
	auto result = Query(snapshot, query);
	result->ThrowIfError("Failed to read the partition values of the files from DuckLake: ");
	for (auto &row : *result) {
		auto position = file_positions.find(row.GetValue<idx_t>(0));
		if (position == file_positions.end()) {
			continue;
		}
		auto &file = files[position->second];
		if (!row.IsNull(1)) {
			file.partition_id = row.GetValue<idx_t>(1);
		}
		DuckLakeFilePartition partition_value;
		partition_value.partition_column_idx = row.GetValue<idx_t>(2);
		partition_value.partition_value = row.IsNull(3) ? Value(LogicalType::VARCHAR) : Value(row.GetValue<string>(3));
		file.partition_values.push_back(std::move(partition_value));
	}
}

map<idx_t, set<idx_t>> DuckLakeMetadataManager::ReadInlinedFileDeletions(
    TableIndex table_id, DuckLakeSnapshot snapshot, bool include_local_changes,
    optional_ptr<map<idx_t, unordered_map<idx_t, idx_t>>> inherited_deletions,
    optional_ptr<map<idx_t, unordered_map<idx_t, idx_t>>> own_deletions) {
	map<idx_t, set<idx_t>> result;
	auto inlined_table_name = GetInlinedDeletionTableName(table_id, snapshot, include_local_changes);
	if (inlined_table_name.empty()) {
		return result;
	}
	// the deletions are returned with the snapshot that deleted each row, those of the attached branch apart
	auto query = StringUtil::Format("SELECT file_id, row_id%s FROM {METADATA_CATALOG}.%s WHERE %s",
	                                inherited_deletions ? ", begin_snapshot, branch_id" : "", inlined_table_name,
	                                InlinedDeletionView("", "{SNAPSHOT_ID}"));
	auto query_result = Query(snapshot, query);
	query_result->ThrowIfError("Failed to read inlined file deletions from DuckLake: ");
	auto attached_branch_id = transaction.GetCatalog().AttachedBranchId();
	for (auto &row : *query_result) {
		auto file_id = row.GetValue<idx_t>(0);
		auto row_id = row.GetValue<idx_t>(1);
		result[file_id].insert(row_id);
		if (!inherited_deletions) {
			continue;
		}
		if (row.GetValue<idx_t>(3) != attached_branch_id) {
			(*inherited_deletions)[file_id].emplace(row_id, row.GetValue<idx_t>(2));
		} else if (own_deletions) {
			(*own_deletions)[file_id].emplace(row_id, row.GetValue<idx_t>(2));
		}
	}
	return result;
}

unordered_set<idx_t> DuckLakeMetadataManager::GetFileIdsWithInlinedDeletions(TableIndex table_id,
                                                                             DuckLakeSnapshot snapshot) {
	unordered_set<idx_t> result;
	auto inlined_table_name = GetInlinedDeletionTableName(table_id, snapshot);
	if (inlined_table_name.empty()) {
		return result;
	}
	auto query = StringUtil::Format("SELECT DISTINCT file_id FROM {METADATA_CATALOG}.%s WHERE %s", inlined_table_name,
	                                InlinedDeletionView("", "{SNAPSHOT_ID}"));
	auto query_result = Query(snapshot, query);
	query_result->ThrowIfError("Failed to read inlined file deletion IDs from DuckLake: ");
	for (auto &row : *query_result) {
		result.insert(row.GetValue<idx_t>(0));
	}
	return result;
}

unordered_set<string> DuckLakeMetadataManager::ReadTableNames(QueryResult &result) {
	result.ThrowIfError("Failed to list the DuckLake inlined deletion tables: ");
	unordered_set<string> tables;
	for (auto &row : result) {
		tables.insert(row.GetValue<string>(0));
	}
	return tables;
}

unordered_set<string> DuckLakeMetadataManager::ListMetadataTables(const string &prefix) {
	unordered_set<string> tables;
	for (auto &name : GetMetadataTableNames()) {
		if (StringUtil::StartsWith(name, prefix)) {
			tables.insert(name);
		}
	}
	return tables;
}

unordered_set<string> DuckLakeMetadataManager::ListInlinedDeletionTables() {
	return ListMetadataTables(INLINED_DELETION_TABLE_PREFIX);
}

vector<pair<TableIndex, DuckLakeInlinedTableInfo>>
DuckLakeMetadataManager::ReadInlinedTableRegistrations(const vector<idx_t> &branch_ids) {
	// before 2.0 every registration is one of main
	bool row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	string query = "SELECT table_id, table_name FROM {METADATA_CATALOG}.ducklake_inlined_data_tables;";
	if (row_visibility) {
		set<idx_t> registrars(branch_ids.begin(), branch_ids.end());
		registrars.insert(0);
		query = StringUtil::Format("SELECT table_id, table_name, schema_version, branch_id FROM {METADATA_CATALOG}."
		                           "ducklake_inlined_data_tables WHERE branch_id IN (%s);",
		                           GenerateIDList(registrars));
	}
	auto result = Query(query);
	result->ThrowIfError("Failed to list the inlined data tables of DuckLake: ");
	vector<pair<TableIndex, DuckLakeInlinedTableInfo>> registrations;
	for (auto &row : *result) {
		// a row without a table id or a schema version takes the invalid index in its place
		TableIndex table_id;
		TryReadValue(row, 0, table_id.index);
		DuckLakeInlinedTableInfo inlined_table {row.GetValue<Identifier>(1), DConstants::INVALID_INDEX, 0};
		if (row_visibility) {
			TryReadValue(row, 2, inlined_table.schema_version);
			inlined_table.branch_id = row.GetValue<idx_t>(3);
		}
		registrations.emplace_back(table_id, std::move(inlined_table));
	}
	return registrations;
}

DuckLakeInlinedTables DuckLakeMetadataManager::ListInlinedTables(const vector<idx_t> &branch_ids) {
	DuckLakeInlinedTables tables;
	for (auto &registration : ReadInlinedTableRegistrations(branch_ids)) {
		auto &inlined_table = registration.second;
		if (inlined_table.branch_id == 0) {
			tables.payloads.push_back(std::move(inlined_table.table_name));
			continue;
		}
		// the batch drops the table by this name, so the name has to carry its row
		VerifyInlinedTableName(inlined_table.table_name, registration.first, inlined_table.branch_id,
		                       inlined_table.schema_version);
		tables.branch_payloads[inlined_table.branch_id].push_back(std::move(inlined_table.table_name));
	}
	std::sort(tables.payloads.begin(), tables.payloads.end());
	for (auto &entry : tables.branch_payloads) {
		std::sort(entry.second.begin(), entry.second.end());
	}
	// the deletion tables are not registered, the listing of the schema names them
	for (auto &name : ListInlinedDeletionTables()) {
		if (InlinedDeletionTableId(name).IsValid()) {
			tables.deletion_tables.push_back(Identifier(name));
		}
	}
	std::sort(tables.deletion_tables.begin(), tables.deletion_tables.end());
	return tables;
}

//! The rows of a file table whose events all name one of the branches
static string BranchFilesQuery(const string &file_table, const string &event_table, const string &id_column,
                               const string &branch_ids, const string &kept) {
	// an event a merge takes from a row it deletes is no event of that row
	auto own = kept.empty() ? string() : " AND NOT (" + kept + ")";
	auto other = StringUtil::Format("v.branch_id NOT IN (%s)", branch_ids);
	if (!kept.empty()) {
		other = "(" + other + " OR " + kept + ")";
	}
	return StringUtil::Format(R"(
SELECT f.%s, f.table_id, f.path, f.path_is_relative
FROM {METADATA_CATALOG}.%s f
WHERE EXISTS (SELECT 1 FROM {METADATA_CATALOG}.%s v
              WHERE v.%s = f.%s AND v.branch_id IN (%s)%s)
  AND NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.%s v
                  WHERE v.%s = f.%s AND %s);)",
	                          id_column, file_table, event_table, id_column, id_column, branch_ids, own, event_table,
	                          id_column, id_column, other);
}

DuckLakeBranchFiles DuckLakeMetadataManager::ListBranchFiles(const vector<idx_t> &branch_ids,
                                                             const map<idx_t, idx_t> &kept) {
	vector<string> ids;
	for (auto &branch_id : branch_ids) {
		ids.push_back(to_string(branch_id));
	}
	auto id_list = StringUtil::Join(ids, ", ");
	vector<string> kept_events;
	for (auto &entry : kept) {
		kept_events.push_back(
		    StringUtil::Format("(v.branch_id = %llu AND v.snapshot_id <= %llu)", entry.first, entry.second));
	}
	auto kept_filter = StringUtil::Join(kept_events, " OR ");
	auto list_files = [&](const string &file_table, const string &event_table, const string &id_column) {
		auto result = Query(BranchFilesQuery(file_table, event_table, id_column, id_list, kept_filter));
		result->ThrowIfError("Failed to list the files of dropped branches of DuckLake: ");
		vector<DuckLakeBranchFile> files;
		for (auto &row : *result) {
			DuckLakeBranchFile file;
			file.id = DataFileIndex(row.GetValue<idx_t>(0));
			file.table_id = TableIndex(row.GetValue<idx_t>(1));
			file.path = ReadPath(row, 2);
			files.push_back(std::move(file));
		}
		// the statements of the drop name the files in the order of their ids
		std::sort(files.begin(), files.end(), [](const DuckLakeBranchFile &left, const DuckLakeBranchFile &right) {
			return left.id.index < right.id.index;
		});
		return files;
	};
	DuckLakeBranchFiles files;
	files.data_files = list_files("ducklake_data_file", "ducklake_file_visibility", "data_file_id");
	files.delete_files = list_files("ducklake_delete_file", "ducklake_delete_file_visibility", "delete_file_id");
	return files;
}

shared_ptr<const unordered_set<string>> DuckLakeMetadataManager::InlinedDeletionTables() {
	// keyed by the transaction's newest snapshot, which an attach at an older snapshot reads too
	return transaction.GetCatalog().GetInlinedDeletionTables(transaction.GetNewestVisibleSnapshotId(),
	                                                         [&]() { return ListInlinedDeletionTables(); });
}

static bool MetadataTableExists(DuckLakeTransaction &transaction, const Identifier &table_name) {
	auto &catalog = transaction.GetCatalog();
	return transaction.GetConnection().TableInfo(catalog.MetadataDatabaseName(), catalog.MetadataSchemaName(),
	                                             table_name) != nullptr;
}

bool DuckLakeMetadataManager::RegisteredInlinedTableExists(const Identifier &table_name) {
	if (ListsInlinedDeletionTables()) {
		// the server lists its tables, the catalog of the client can miss one another connection created
		return ListMetadataTables("ducklake_inlined_data_").count(table_name.GetIdentifierName()) > 0;
	}
	return MetadataTableExists(transaction, table_name);
}

bool DuckLakeMetadataManager::KeepsInlinedDeletionVerdicts(optional_ptr<const DuckLakeBranchChain> read_chain) const {
	if (read_chain) {
		// the snapshot of a read of a given chain is none of the attach, whose snapshots key the verdicts
		return false;
	}
	// a flush of main creates the table with rows below the head of a branch, whose snapshot keys the verdicts
	return !transaction.GetCatalog().OnBranch();
}

bool DuckLakeMetadataManager::InlinedDeletionTableExists(const Identifier &table_name,
                                                         optional_ptr<const DuckLakeBranchChain> read_chain) {
	if (ListsInlinedDeletionTables()) {
		if (!KeepsInlinedDeletionVerdicts(read_chain)) {
			return ListInlinedDeletionTables().count(table_name.GetIdentifierName()) > 0;
		}
		return InlinedDeletionTables()->count(table_name.GetIdentifierName()) > 0;
	}
	return MetadataTableExists(transaction, table_name);
}

bool DuckLakeMetadataManager::CommittedInlinedDeletionTableExists(const Identifier &table_name) {
	// one listing per commit attempt, another process may have created the table after this snapshot's listing
	if (ListsInlinedDeletionTables()) {
		if (!committed_inlined_deletion_tables) {
			committed_inlined_deletion_tables = make_uniq<unordered_set<string>>(ListInlinedDeletionTables());
		}
		return committed_inlined_deletion_tables->count(table_name.GetIdentifierName()) > 0;
	}
	return MetadataTableExists(transaction, table_name);
}

Identifier DuckLakeMetadataManager::GetInlinedDeletionTableName(TableIndex table_id, DuckLakeSnapshot snapshot,
                                                                bool include_local_changes,
                                                                optional_ptr<const DuckLakeBranchChain> read_chain) {
	// The table name is always deterministic
	auto table_name = InlinedFileDeletionTableName(table_id);

	if (include_local_changes) {
		transaction.MarkBranchListing();
	}
	// a reader of local changes reads the flushed deletions from local delete files
	if (include_local_changes && transaction.InlinedFileDeletionsFlushed(table_id)) {
		return Identifier();
	}

	// Check per-transaction cache first (covers tables created in this transaction)
	{
		lock_guard<mutex> guard(delete_inlined_table_cache_lock);
		if (delete_inlined_table_cache.find(table_id.index) != delete_inlined_table_cache.end()) {
			return table_name;
		}
	}

	// Check catalog-level cache (persists across transactions)
	auto &catalog = transaction.GetCatalog();
	bool keep_verdict = KeepsInlinedDeletionVerdicts(read_chain);
	if (keep_verdict &&
	    catalog.CheckInlinedDeletionTableCache(table_id, snapshot) == InlinedDeletionCacheResult::DOES_NOT_EXIST) {
		return Identifier(); // known to not exist
	}
	// A committed table may not be visible in this transaction's catalog snapshot.
	if (InlinedDeletionTableExists(table_name, read_chain)) {
		{
			lock_guard<mutex> guard(delete_inlined_table_cache_lock);
			delete_inlined_table_cache.insert(table_id.index);
		}
		if (keep_verdict) {
			catalog.CacheInlinedDeletionTableResult(table_id, snapshot, true);
		}
		return table_name;
	}
	if (keep_verdict) {
		catalog.CacheInlinedDeletionTableResult(table_id, snapshot, false);
	}
	return Identifier();
}

void DuckLakeMetadataManager::CheckInlinedDataReadError(QueryResult &result, const Identifier &inlined_table_name) {
	if (!result.HasError()) {
		return;
	}
	if (!inlined_table_name.empty()) {
		// the leading metadata column reveals whether the table matches this session's catalog version
		auto probe = Query(StringUtil::Format("SELECT * FROM {METADATA_CATALOG}.%s LIMIT 0", inlined_table_name));
		if (!probe->HasError() && !probe->GetNames().empty()) {
			auto &first_column = probe->GetNames()[0];
			bool prefixed_catalog = transaction.GetCatalog().SupportsV1_1Metadata();
			if (prefixed_catalog && first_column == DuckLakeInlinedColNames(false).row_id) {
				result.GetErrorObject().Throw(
				    "Failed to read inlined data from DuckLake. If this catalog was written by an older DuckLake "
				    "version, reattach with AUTOMATIC_MIGRATION TRUE to rename the inlined metadata columns: ");
			}
			if (!prefixed_catalog && first_column == DuckLakeInlinedColNames(true).row_id) {
				result.GetErrorObject().Throw(
				    "Failed to read inlined data from DuckLake. The catalog was migrated by another connection, "
				    "reattach to pick up the new version: ");
			}
		}
	}
	result.GetErrorObject().Throw("Failed to read inlined data from DuckLake: ");
}

shared_ptr<DuckLakeInlinedData> DuckLakeMetadataManager::TransformInlinedData(QueryResult &result,
                                                                              const vector<LogicalType> &expected_types,
                                                                              const Identifier &inlined_table_name) {
	CheckInlinedDataReadError(result, inlined_table_name);

	auto &context = *transaction.GetConnection().context;
	auto &result_types = result.GetTypes();
	if (result_types.size() != expected_types.size()) {
		// LCOV_EXCL_START
		throw InvalidInputException("Failed to read inlined data from DuckLake table %s: expected %llu columns "
		                            "but read %llu",
		                            inlined_table_name, expected_types.size(), result_types.size());
		// LCOV_EXCL_STOP
	}
	for (idx_t i = 0; i < expected_types.size(); i++) {
		if (result_types[i] != expected_types[i]) {
			throw InvalidInputException("Failed to read inlined data from DuckLake table %s: expected %s for "
			                            "column %llu but read %s",
			                            inlined_table_name, expected_types[i], i + 1, result_types[i]);
		}
	}
	auto data = make_uniq<ColumnDataCollection>(context, expected_types);
	while (auto chunk = result.Fetch()) {
		data->Append(*chunk);
	}
	auto inlined_data = make_shared_ptr<DuckLakeInlinedData>();
	inlined_data->data = std::move(data);
	return inlined_data;
}

//! The payload versions born in the view of the chain at or before the read snapshot
static string InlinedBirthView(const DuckLakeBranchChain &chain, const DuckLakeInlinedColNames &col_names) {
	return ChainView(chain, "inlined_data", col_names.begin_snapshot.GetIdentifierName(), "{SNAPSHOT_ID}",
	                 col_names.branch_id.GetIdentifierName());
}

static string GetProjection(const vector<string> &columns_to_read) {
	vector<string> projections;
	for (idx_t i = 0; i < columns_to_read.size(); i++) {
		// alias to avoid duplicate name in PG
		projections.push_back(columns_to_read[i] + StringUtil::Format(" AS col%d", i + 1));
	}
	return StringUtil::Join(projections, ", ");
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadInlinedData(DuckLakeSnapshot snapshot,
                                                                 const DuckLakeInlinedTableInfo &inlined_table,
                                                                 const vector<string> &columns_to_read) {
	auto &inlined_table_name = inlined_table.table_name;
	auto &catalog = transaction.GetCatalog();
	auto projection = GetProjection(columns_to_read);
	auto col_names = InlinedColNames();
	if (catalog.OnBranch()) {
		// the versions born in the view of the chain that no end of the view closes
		return Query(snapshot,
		             StringUtil::Format(R"(
SELECT %s
FROM {METADATA_CATALOG}.%s inlined_data
WHERE %s
ORDER BY %s ASC;)",
		                                projection, inlined_table_name,
		                                RowVisibility(catalog.AttachedChain(), "inlined_data",
		                                              InlinedRowKind(inlined_table_name, col_names), "{SNAPSHOT_ID}"),
		                                col_names.row_id));
	}
	auto result =
	    Query(snapshot, StringUtil::Format(R"(
SELECT %s
FROM %s inlined_data
WHERE {SNAPSHOT_ID} >= %s AND ({SNAPSHOT_ID} < %s OR %s IS NULL)
ORDER BY %s ASC;)",
	                                       projection, InlinedRowSource(inlined_table), col_names.begin_snapshot,
	                                       col_names.end_snapshot, col_names.end_snapshot, col_names.row_id));
	return result;
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadInlinedDataChanges(DuckLakeSnapshot start_snapshot,
                                                                        DuckLakeSnapshot end_snapshot,
                                                                        const DuckLakeInlinedTableInfo &inlined_table,
                                                                        const vector<string> &columns_to_read,
                                                                        const Identifier &snapshot_column) {
	auto projection = GetProjection(columns_to_read);
	return Query(end_snapshot, StringUtil::Format(R"(
SELECT %s
FROM %s inlined_data
WHERE inlined_data.%s >= %d AND inlined_data.%s <= {SNAPSHOT_ID};)",
	                                              projection, InlinedRowSource(inlined_table), snapshot_column,
	                                              start_snapshot.snapshot_id, snapshot_column));
}

unique_ptr<QueryResult>
DuckLakeMetadataManager::ReadInlinedDataInsertions(DuckLakeSnapshot start_snapshot, DuckLakeSnapshot end_snapshot,
                                                   const DuckLakeInlinedTableInfo &inlined_table,
                                                   const vector<string> &columns_to_read) {
	auto &inlined_table_name = inlined_table.table_name;
	auto &catalog = transaction.GetCatalog();
	auto col_names = InlinedColNames();
	if (catalog.OnBranch()) {
		// the versions born in the view from the start snapshot on, ended ones included
		return Query(end_snapshot, StringUtil::Format(R"(
SELECT %s
FROM {METADATA_CATALOG}.%s inlined_data
WHERE %s AND inlined_data.%s >= %d;)",
		                                              GetProjection(columns_to_read), inlined_table_name,
		                                              InlinedBirthView(catalog.AttachedChain(), col_names),
		                                              col_names.begin_snapshot, start_snapshot.snapshot_id));
	}
	return ReadInlinedDataChanges(start_snapshot, end_snapshot, inlined_table, columns_to_read,
	                              col_names.begin_snapshot);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadInlinedDataDeletions(DuckLakeSnapshot start_snapshot,
                                                                          DuckLakeSnapshot end_snapshot,
                                                                          const DuckLakeInlinedTableInfo &inlined_table,
                                                                          const vector<string> &columns_to_read) {
	auto &inlined_table_name = inlined_table.table_name;
	auto &catalog = transaction.GetCatalog();
	auto col_names = InlinedColNames();
	if (catalog.OnBranch()) {
		// the versions whose end in the view lies from the start snapshot on, with that end under the 1.x name
		auto &chain = catalog.AttachedChain();
		auto kind = InlinedRowKind(inlined_table_name, col_names);
		return Query(end_snapshot,
		             StringUtil::Format(R"(
SELECT %s
FROM (SELECT inlined_data.*, inlined_data_end.end_snapshot AS %s
      FROM {METADATA_CATALOG}.%s inlined_data
      JOIN {METADATA_CATALOG}.ducklake_inlined_data_visibility inlined_data_end
          ON %s AND inlined_data_end.row_branch_id = inlined_data.%s
             AND inlined_data_end.row_snapshot = inlined_data.%s
      WHERE %s AND %s AND inlined_data_end.end_snapshot >= %d) inlined_data;)",
		                                GetProjection(columns_to_read), col_names.end_snapshot, inlined_table_name,
		                                KeyMatches(kind, "inlined_data_end", "inlined_data"), col_names.branch_id,
		                                col_names.begin_snapshot, InlinedBirthView(chain, col_names),
		                                ChainView(chain, "inlined_data_end", "end_snapshot", "{SNAPSHOT_ID}"),
		                                start_snapshot.snapshot_id));
	}
	return ReadInlinedDataChanges(start_snapshot, end_snapshot, inlined_table, columns_to_read, col_names.end_snapshot);
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadAllInlinedDataForFlush(
    DuckLakeSnapshot snapshot, const DuckLakeInlinedTableInfo &inlined_table, const DuckLakeTableEntry &table,
    const string &sort_order_sql, const vector<string> &columns_to_read) {
	auto projection = GetProjection(columns_to_read);
	auto col_names = InlinedColNames();
	auto order = InlinedFlushOrder(sort_order_sql);
	// a flush moves the rows of the attached branch
	auto source = InlinedFlushSource(inlined_table, table, transaction.GetCatalog().AttachedBranchId());
	if (!sort_order_sql.empty()) {
		// a window ORDER BY binds the source columns, never the projection aliases
		order = "ROW_NUMBER() OVER (ORDER BY " + order + ") ASC";
	}
	auto result = Query(snapshot, StringUtil::Format(R"(
SELECT %s
FROM %s inlined_data
WHERE {SNAPSHOT_ID} >= %s
ORDER BY %s;)",
	                                                 projection, source, col_names.begin_snapshot, order));
	return result;
}

DuckLakeDeletedRowVersions
DuckLakeMetadataManager::GetDeletedInlinedRowVersions(DuckLakeTableEntry &table,
                                                      const DuckLakeInlinedTableInfo &inlined_table,
                                                      DuckLakeSnapshot snapshot, DuckLakeRehomedRowEnds &rehomed_rows) {
	auto &inlined_table_name = inlined_table.table_name;
	auto col_names = InlinedColNames();
	string query;
	bool row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	auto branch_id = transaction.GetCatalog().AttachedBranchId();
	if (row_visibility) {
		// the ends of the branch name the dead versions, the ends of other branches on the moved versions are rehomed
		query = StringUtil::Format("SELECT row_id, row_snapshot, branch_id, end_snapshot "
		                           "FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility "
		                           "WHERE table_id = %d AND row_branch_id = %d AND row_snapshot <= {SNAPSHOT_ID} "
		                           "AND (branch_id <> %d OR end_snapshot <= {SNAPSHOT_ID});",
		                           InlinedTableId(inlined_table_name), branch_id, branch_id);
	} else {
		query = StringUtil::Format(
		    "SELECT %s, %s, %s FROM %s inlined_data WHERE {SNAPSHOT_ID} >= %s AND %s IS NOT NULL;", col_names.row_id,
		    col_names.begin_snapshot, col_names.end_snapshot, InlinedFlushSource(inlined_table, table),
		    col_names.begin_snapshot, col_names.end_snapshot);
	}
	auto result = Query(snapshot, query);
	CheckInlinedDataReadError(*result, inlined_table_name);
	DuckLakeDeletedRowVersions deleted_rows;
	for (auto &row : *result) {
		auto version = make_pair(row.GetValue<int64_t>(0), row.GetValue<int64_t>(1));
		if (row_visibility && row.GetValue<idx_t>(2) != branch_id) {
			rehomed_rows[version].push_back({row.GetValue<idx_t>(2), row.GetValue<idx_t>(3)});
			continue;
		}
		deleted_rows.emplace(version, row.GetValue<int64_t>(row_visibility ? 3 : 2));
	}
	return deleted_rows;
}

vector<DuckLakeInlinedFileDeletionEntry>
DuckLakeMetadataManager::GetInlinedFileDeletionsForFlush(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
                                                         bool &has_unlisted_files) {
	vector<DuckLakeInlinedFileDeletionEntry> deletions;
	auto table_id = table.GetTableId();
	auto inlined_table_name = GetInlinedDeletionTableName(table_id, snapshot);
	if (inlined_table_name.empty()) {
		return deletions;
	}
	// the files of the deletions alone, so the join does not read the events of every file of the table
	auto file_ids = StringUtil::Format("SELECT file_id FROM {METADATA_CATALOG}.%s", inlined_table_name);
	auto data_files = DataFileSource(WritesFileVisibilityEvents(), transaction.GetCatalog().AttachedChain(),
	                                 "{METADATA_CATALOG}", table_id.index, file_ids);
	// the inlined deletions with the delete file active when their data file was last visible
	auto result = Query(snapshot, StringUtil::Format(R"(
SELECT data.data_file_id, data.path, data.path_is_relative, del.row_id, del.begin_snapshot,
       existing_del.delete_file_id, existing_del.path as del_path, existing_del.path_is_relative as del_path_is_relative,
       existing_del.begin_snapshot as del_begin_snapshot, existing_del.encryption_key as del_encryption_key,
       existing_del.format as del_format, existing_del.file_size_bytes as del_file_size_bytes,
       existing_del.footer_size as del_footer_size, existing_del.delete_count as del_delete_count
FROM {METADATA_CATALOG}.%s del
LEFT JOIN %s data ON del.file_id = data.data_file_id
LEFT JOIN %s existing_del
    ON del.file_id = existing_del.data_file_id AND existing_del.table_id = %d
       AND {SNAPSHOT_ID} >= existing_del.begin_snapshot
       AND (existing_del.end_snapshot IS NULL
            OR existing_del.end_snapshot >= COALESCE(data.end_snapshot, {SNAPSHOT_ID} + 1))
WHERE %s OR data.data_file_id IS NULL
	)",
	                                                 inlined_table_name, data_files, DeleteFiles(table_id),
	                                                 table_id.index, InlinedDeletionView("del", "{SNAPSHOT_ID}")));
	result->ThrowIfError("Failed to query inlined file deletions for flush: ");
	auto &separator = transaction.GetCatalog().Separator();
	for (auto &row : *result) {
		if (row.IsNull(0)) {
			// no snapshot reads the deletions of a data file that left the catalog, so no delete file takes them
			has_unlisted_files = true;
			continue;
		}
		DuckLakeInlinedFileDeletionEntry entry;
		entry.file_id = DataFileIndex(row.GetValue<idx_t>(0));
		DuckLakePath data_file_path {row.GetValue<string>(1), row.GetValue<bool>(2)};
		entry.data_file_path = FromRelativePath(data_file_path, table.DataPath(), separator);
		entry.row_id = NumericCast<idx_t>(row.GetValue<int64_t>(3));
		entry.begin_snapshot = row.GetValue<idx_t>(4);
		if (!row.IsNull(5)) {
			entry.delete_file_id = DataFileIndex(row.GetValue<idx_t>(5));
			DuckLakePath delete_file_path {row.GetValue<string>(6), row.GetValue<bool>(7)};
			entry.delete_file.path = FromRelativePath(delete_file_path, table.DataPath(), separator);
			entry.delete_file_begin_snapshot = row.GetValue<idx_t>(8);
			ReadEncryptionKey(row, 9, entry.delete_file.encryption_key);
			if (!row.IsNull(10)) {
				entry.delete_file.format = DeleteFileFormatFromString(row.GetValue<string>(10));
			}
			// readers of remote storage such as Azure take the size as given instead of looking it up
			TryReadValue(row, 11, entry.delete_file.file_size_bytes);
			entry.delete_file.footer_size = OptIdx(row, 12);
			entry.delete_file.row_count = OptIdx(row, 13);
		}
		deletions.push_back(std::move(entry));
	}
	return deletions;
}

string DuckLakeMetadataManager::ReadInlinedDataAggregatesSql(const Identifier &inlined_table_name,
                                                             const string &select_list,
                                                             const DuckLakeInlinedColNames &col_names,
                                                             bool row_visibility) {
	return StringUtil::Format(R"(
SELECT %s
FROM %s inlined_data
WHERE {SNAPSHOT_ID} >= %s AND ({SNAPSHOT_ID} < %s OR %s IS NULL);
)",
	                          select_list, InlinedRowSource(inlined_table_name, col_names, row_visibility),
	                          col_names.begin_snapshot, col_names.end_snapshot, col_names.end_snapshot);
}

//! The columns of a data file and of the stats of one of its columns that the stats of a table are merged from
static string FileColumnStatsSelectList(bool include_exactness) {
	string select_list = "data.data_file_id, data.record_count, data.file_size_bytes,\n"
	                     "       stats.column_id, stats.value_count, stats.null_count, stats.min_value, "
	                     "stats.max_value,\n"
	                     "       stats.contains_nan, stats.extra_stats";
	if (include_exactness) {
		select_list += ", stats.min_is_exact, stats.max_is_exact";
	}
	return select_list;
}

string DuckLakeMetadataManager::ReadFileColumnStatsForTableSql(TableIndex table_id, bool include_exactness,
                                                               bool file_events) {
	return StringUtil::Format("\nSELECT " + FileColumnStatsSelectList(include_exactness) + R"(
FROM %s data
LEFT JOIN {METADATA_CATALOG}.ducklake_file_column_stats stats
    ON stats.data_file_id = data.data_file_id AND stats.table_id = %d
WHERE data.table_id = %d
  AND data.data_file_id < {NEXT_FILE_ID}
  AND {SNAPSHOT_ID} >= data.begin_snapshot
  AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL)
ORDER BY data.data_file_id ASC;
)",
	                          DataFileSource(file_events, "{METADATA_CATALOG}", table_id.index), table_id.index,
	                          table_id.index);
}

string DuckLakeMetadataManager::FileColumnStatsQuery(const set<DataFileIndex> &file_ids, bool include_exactness) {
	return StringUtil::Format("\nSELECT " + FileColumnStatsSelectList(include_exactness) + R"(
FROM {METADATA_CATALOG}.ducklake_data_file data
LEFT JOIN {METADATA_CATALOG}.ducklake_file_column_stats stats
    ON stats.data_file_id = data.data_file_id AND stats.table_id = data.table_id
WHERE data.data_file_id IN (%s)
ORDER BY data.data_file_id ASC;
)",
	                          GenerateIDList(file_ids));
}

//! The schema and table paths of the listed tables, read by ReadTablePath
static string TablePathsQuery(const string &table_ids) {
	return StringUtil::Format(R"(
SELECT
	t.table_id,
	s.path AS s_path,
	s.path_is_relative AS s_path_is_relative,
	t.path AS t_path,
	t.path_is_relative AS t_path_is_relative
FROM {METADATA_CATALOG}.ducklake_schema s
JOIN {METADATA_CATALOG}.ducklake_table t
USING (schema_id)
WHERE table_id IN (%s);)",
	                          table_ids);
}

static string ReadTablePath(const QueryResultRow &row, const string &data_path, const string &separator) {
	auto resolved_schema_path = ReadPathOrParent(row, 1, data_path, separator);
	return ReadPathOrParent(row, 3, resolved_schema_path, separator);
}

string DuckLakeMetadataManager::GetPath(TableIndex table_id, const vector<DuckLakeTableInfo> &new_tables) {
	lock_guard<mutex> guard(paths_lock);
	// get the path from the list of cached paths
	auto entry = table_paths.find(table_id);
	if (entry != table_paths.end()) {
		return entry->second;
	}
	// get the path from the current snapshot if possible
	auto &catalog = transaction.GetCatalog();
	auto table = catalog.GetEntryById(transaction, transaction.GetSnapshot(), table_id);
	string path;
	if (table) {
		path = table->Cast<DuckLakeTableEntry>().DataPath();
	} else {
		auto &data_path = catalog.DataPath();
		unordered_map<idx_t, string> paths;
		GetPathsForTables(
		    {table_id}, new_tables, [](TableIndex) { return string(); }, [&](string query) { return Query(query); },
		    data_path, GetPathSeparator(data_path), paths);
		path = std::move(paths[table_id.index]);
	}
	table_paths.emplace(table_id, path);
	return path;
}

void DuckLakeMetadataManager::LoadTablePaths(const vector<TableIndex> &table_ids) {
	auto &catalog = transaction.GetCatalog();
	set<TableIndex> missing;
	{
		lock_guard<mutex> guard(paths_lock);
		for (auto &table_id : table_ids) {
			if (table_paths.find(table_id) != table_paths.end()) {
				continue;
			}
			if (catalog.GetEntryById(transaction, transaction.GetSnapshot(), table_id)) {
				continue;
			}
			missing.insert(table_id);
		}
	}
	if (missing.empty()) {
		return;
	}
	auto result = Query(TablePathsQuery(GenerateIDList(missing)));
	result->ThrowIfError("Failed to get table paths from DuckLake: ");
	auto &data_path = catalog.DataPath();
	auto separator = GetPathSeparator(data_path);
	lock_guard<mutex> guard(paths_lock);
	for (auto &row : *result) {
		table_paths.emplace(TableIndex(row.GetValue<idx_t>(0)), ReadTablePath(row, data_path, separator));
	}
}

DuckLakePath DuckLakeMetadataManager::GetRelativePath(const string &path) {
	auto &data_path = transaction.GetCatalog().DataPath();
	return GetRelativePath(path, data_path);
}

DuckLakePath DuckLakeMetadataManager::GetRelativePath(TableIndex table_id, const string &path,
                                                      const vector<DuckLakeTableInfo> &new_tables) {
	return GetRelativePath(path, GetPath(table_id, new_tables));
}

DuckLakePath DuckLakeMetadataManager::GetRelativePath(const string &path, const string &data_path) {
	return GetRelativePath(path, data_path, GetPathSeparator(path));
}

string DuckLakeMetadataManager::GetPathSeparator(const string &path) {
	auto &catalog = transaction.GetCatalog();
	if (!catalog.DataPath().empty()) {
		// use the cached separator from the catalog
		return catalog.Separator();
	}
	// if catalog is not loaded, use the file system
	return DuckLakeUtil::PathSeparator(GetFileSystem(), path);
}

string DuckLakeMetadataManager::StorePath(string path) {
	auto separator = GetPathSeparator(path);
	return StorePath(std::move(path), separator);
}

string DuckLakeMetadataManager::LoadPath(string path) {
	auto separator = GetPathSeparator(path);
	return LoadPath(std::move(path), separator);
}

string DuckLakeMetadataManager::FromRelativePath(const DuckLakePath &path, const string &base_path) {
	return LoadPath(path.path_is_relative ? base_path + path.path : path.path);
}

string DuckLakeMetadataManager::FromRelativePath(const DuckLakePath &path) {
	return FromRelativePath(path, transaction.GetCatalog().DataPath());
}

string DuckLakeMetadataManager::FromRelativePath(TableIndex table_id, const DuckLakePath &path) {
	return FromRelativePath(path, GetPath(table_id, {}));
}

string DuckLakeMetadataManager::StorePath(string path, const string &separator) {
	// a remote path is stored as it is, whatever separator the data path uses: its backslashes are part of the key
	if (separator.empty() || separator == "/" || DuckLakeUtil::IsRemotePath(path)) {
		return path;
	}
	// LCOV_EXCL_START
	return StringUtil::Replace(path, separator, "/");
	// LCOV_EXCL_STOP
}

string DuckLakeMetadataManager::LoadPath(string path, const string &separator) {
	// a URL, absolute or resolved against a parent, keeps its slashes whatever the data path uses
	if (separator.empty() || separator == "/" || DuckLakeUtil::IsURL(path)) {
		return path;
	}
	// LCOV_EXCL_START
	return StringUtil::Replace(path, "/", separator);
	// LCOV_EXCL_STOP
}

string DuckLakeMetadataManager::FromRelativePath(const DuckLakePath &path, const string &base_path,
                                                 const string &separator) {
	if (!path.path_is_relative) {
		return LoadPath(path.path, separator);
	}
	return LoadPath(base_path + path.path, separator);
}

DuckLakePath DuckLakeMetadataManager::GetRelativePath(const string &path, const string &data_path,
                                                      const string &separator) {
	DuckLakePath result;
	if (StringUtil::StartsWith(path, data_path)) {
		result.path = path.substr(data_path.size());
		result.path_is_relative = true;
	} else {
		result.path = path;
		result.path_is_relative = false;
	}
	// a relative path does not show that its parent is remote
	if (!DuckLakeUtil::IsRemotePath(path)) {
		result.path = StorePath(std::move(result.path), separator);
	}
	return result;
}

string DuckLakeMetadataManager::GetPathForSchema(SchemaIndex schema_id,
                                                 const vector<DuckLakeSchemaInfo> &new_schemas_result,
                                                 const std::function<unique_ptr<QueryResult>(string)> &query_executor,
                                                 const string &base_data_path, const string &separator) {
	for (auto &schema : new_schemas_result) {
		if (schema_id == schema.id) {
			return FromRelativePath(DuckLakePath {schema.path, false}, base_data_path, separator);
		}
	}
	auto query = StringUtil::Format(R"(
SELECT path, path_is_relative
FROM {METADATA_CATALOG}.ducklake_schema
WHERE schema_id = %d;)",
	                                schema_id.index);
	auto result = query_executor(query);
	result->ThrowIfError("Failed to get the path of a schema from DuckLake: ");
	for (auto &row : *result) {
		return ReadPathOrParent(row, 0, base_data_path, separator);
	}
	// LCOV_EXCL_START
	throw InvalidInputException("Failed to get path for schema with id %d - schema not found in metadata catalog",
	                            schema_id.index);
	// LCOV_EXCL_STOP
}

void DuckLakeMetadataManager::GetPathsForTables(const set<TableIndex> &table_ids,
                                                const vector<DuckLakeTableInfo> &new_tables,
                                                const std::function<string(TableIndex)> &known_path,
                                                const std::function<unique_ptr<QueryResult>(string)> &query_executor,
                                                const string &base_data_path, const string &separator,
                                                unordered_map<idx_t, string> &paths) {
	// tables created or renamed in this commit carry their absolute path
	unordered_map<idx_t, reference<const DuckLakeTableInfo>> created_tables;
	for (auto &new_table : new_tables) {
		created_tables.emplace(new_table.id.index, new_table);
	}
	set<TableIndex> missing;
	for (auto &table_id : table_ids) {
		auto created = created_tables.find(table_id.index);
		if (created != created_tables.end()) {
			paths[table_id.index] =
			    FromRelativePath(DuckLakePath {created->second.get().path, false}, base_data_path, separator);
			continue;
		}
		auto path = known_path(table_id);
		if (!path.empty()) {
			paths[table_id.index] = std::move(path);
			continue;
		}
		missing.insert(table_id);
	}
	if (missing.empty()) {
		return;
	}
	auto result = query_executor(TablePathsQuery(GenerateIDList(missing)));
	result->ThrowIfError("Failed to get table paths from DuckLake: ");
	for (auto &row : *result) {
		paths.emplace(row.GetValue<idx_t>(0), ReadTablePath(row, base_data_path, separator));
	}
	for (auto &table_id : missing) {
		if (paths.find(table_id.index) == paths.end()) {
			// LCOV_EXCL_START
			throw InvalidInputException("Failed to get path for table with id %d - table not found in metadata catalog",
			                            table_id.index);
			// LCOV_EXCL_STOP
		}
	}
}

static void AppendBigintOrNull(Appender &appender, optional_idx value) {
	if (value.IsValid()) {
		appender.Append<int64_t>(static_cast<int64_t>(value.GetIndex()));
	} else {
		appender.Append(Value());
	}
}

static void AppendStringOrNull(Appender &appender, bool is_valid, const string &value) {
	if (is_valid) {
		appender.Append<string_t>(string_t(value));
	} else {
		appender.Append(Value());
	}
}

static void AppendFileStats(Appender &appender, const DuckLakeColumnStats &stats) {
	appender.Append<int64_t>(static_cast<int64_t>(stats.column_size_bytes));
	if (stats.has_null_count && stats.has_num_values && stats.null_count <= stats.num_values) {
		appender.Append<int64_t>(static_cast<int64_t>(stats.num_values - stats.null_count));
		appender.Append<int64_t>(static_cast<int64_t>(stats.null_count));
	} else {
		appender.Append(Value());
		appender.Append(Value());
	}
	AppendStringOrNull(appender, stats.has_min, stats.min);
	AppendStringOrNull(appender, stats.has_max, stats.max);
	if (stats.has_contains_nan) {
		appender.Append<bool>(stats.contains_nan);
	} else {
		appender.Append(Value());
	}
	string extra_stats;
	bool has_extra_stats = stats.extra_stats && stats.extra_stats->TrySerialize(extra_stats);
	AppendStringOrNull(appender, has_extra_stats, DuckLakeUtil::UnquoteSQLString(extra_stats));
}

// Optimized version using DuckDB Appender API for much faster inserts
void DuckLakeMetadataManager::WriteNewDataFilesWithAppender(DuckLakeSnapshot &commit_snapshot,
                                                            const vector<DuckLakeFileInfo> &new_files,
                                                            const vector<DuckLakeTableInfo> &new_tables) {
	auto &catalog = transaction.GetCatalog();
	auto &connection = transaction.GetConnection();
	const auto &db_name = catalog.MetadataDatabaseName();
	auto schema_name = catalog.MetadataSchemaName();
	if (schema_name.empty()) {
		// LCOV_EXCL_START
		schema_name = "main";
		// LCOV_EXCL_STOP
	}

	// Create appenders for each table
	Appender data_file_appender(connection, db_name, schema_name, "ducklake_data_file");
	Appender column_stats_appender(connection, db_name, schema_name, "ducklake_file_column_stats");
	Appender partition_value_appender(connection, db_name, schema_name, "ducklake_file_partition_value");
	Appender variant_stats_appender(connection, db_name, schema_name, "ducklake_file_variant_stats");

	bool supports_v1_1_metadata = catalog.SupportsV1_1Metadata();
	unique_ptr<Appender> visibility_appender;
	if (catalog.SupportsFileVisibilityEvents()) {
		visibility_appender = make_uniq<Appender>(connection, db_name, schema_name, "ducklake_file_visibility");
	}
	for (auto &file : new_files) {
		auto data_file_index = static_cast<int64_t>(file.id.index);
		auto table_id = static_cast<int64_t>(file.table_id.index);
		int64_t begin_snapshot_val = file.begin_snapshot.IsValid()
		                                 ? static_cast<int64_t>(file.begin_snapshot.GetIndex())
		                                 : static_cast<int64_t>(commit_snapshot.snapshot_id);
		auto path = GetRelativePath(file.table_id, file.file_name, new_tables);

		data_file_appender.BeginRow();
		data_file_appender.Append<int64_t>(data_file_index); // data_file_id
		data_file_appender.Append<int64_t>(table_id);        // table_id
		if (!visibility_appender) {
			data_file_appender.Append<int64_t>(begin_snapshot_val); // begin_snapshot
			data_file_appender.Append(Value());                     // end_snapshot (NULL)
		}
		data_file_appender.Append(Value());                                             // file_order (NULL)
		data_file_appender.Append<string_t>(string_t(path.path));                       // path
		data_file_appender.Append<bool>(path.path_is_relative);                         // path_is_relative
		data_file_appender.Append<string_t>(string_t("parquet"));                       // file_format
		data_file_appender.Append<int64_t>(static_cast<int64_t>(file.row_count));       // record_count
		data_file_appender.Append<int64_t>(static_cast<int64_t>(file.file_size_bytes)); // file_size_bytes
		AppendBigintOrNull(data_file_appender, file.footer_size);
		AppendBigintOrNull(data_file_appender, file.row_id_start);
		AppendBigintOrNull(data_file_appender, file.partition_id);
		if (!file.encryption_key.empty()) {
			data_file_appender.Append<string_t>(string_t(Blob::ToBase64(string_t(file.encryption_key))));
		} else {
			data_file_appender.Append(Value());
		}
		AppendBigintOrNull(data_file_appender,
		                   file.mapping_id.IsValid() ? optional_idx(file.mapping_id.index) : optional_idx());
		AppendBigintOrNull(data_file_appender, file.max_partial_file_snapshot);
		if (supports_v1_1_metadata) {
			AppendBigintOrNull(data_file_appender, file.row_group_count);
		}
		data_file_appender.EndRow();

		if (visibility_appender) {
			// the add event on the branch of the commit
			visibility_appender->AppendRow(NumericCast<int64_t>(commit_snapshot.branch_id), table_id, data_file_index,
			                               begin_snapshot_val, false);
		}

		// Column stats - using typed values directly
		for (auto &column_stats_entry : file.column_stats) {
			auto column_id = static_cast<int64_t>(column_stats_entry.first.index);
			auto &stats = column_stats_entry.second;

			// ducklake_file_column_stats columns:
			// data_file_id, table_id, column_id, column_size_bytes, value_count, null_count,
			// min_value, max_value, contains_nan, extra_stats, min_is_exact, max_is_exact (>= 1.1)
			column_stats_appender.BeginRow();
			column_stats_appender.Append<int64_t>(data_file_index);
			column_stats_appender.Append<int64_t>(table_id);
			column_stats_appender.Append<int64_t>(column_id);
			AppendFileStats(column_stats_appender, stats);
			if (supports_v1_1_metadata) {
				if (stats.has_min) {
					column_stats_appender.Append<bool>(stats.EffectiveMinIsExact());
				} else {
					column_stats_appender.Append(Value());
				}
				if (stats.has_max) {
					column_stats_appender.Append<bool>(stats.EffectiveMaxIsExact());
				} else {
					column_stats_appender.Append(Value());
				}
			}
			column_stats_appender.EndRow();

			// Variant stats from extra_stats
			if (stats.extra_stats && stats.extra_stats->GetStatsType() == DuckLakeExtraStatsType::VARIANT) {
				auto &variant_extra = static_cast<DuckLakeColumnVariantStats &>(*stats.extra_stats);
				for (auto &variant_entry : variant_extra.shredded_field_stats) {
					auto &field_stats = variant_entry.second.field_stats;

					// ducklake_file_variant_stats columns:
					// data_file_id, table_id, column_id, variant_path, shredded_type, column_size_bytes,
					// value_count, null_count, min_value, max_value, contains_nan, extra_stats
					variant_stats_appender.BeginRow();
					variant_stats_appender.Append<int64_t>(data_file_index);
					variant_stats_appender.Append<int64_t>(table_id);
					variant_stats_appender.Append<int64_t>(column_id);
					variant_stats_appender.Append<string_t>(string_t(variant_entry.first));
					variant_stats_appender.Append<string_t>(
					    string_t(DuckLakeTypes::ToString(variant_entry.second.shredded_type)));
					AppendFileStats(variant_stats_appender, field_stats);
					variant_stats_appender.EndRow();
				}
			}
		}

		// Partition values
		if (file.partition_id.IsValid() == file.partition_values.empty()) {
			throw InternalException("File should either not be partitioned, or have partition values");
		}
		for (auto &part_val : file.partition_values) {
			// ducklake_file_partition_value columns:
			// data_file_id, table_id, partition_key_index, partition_value
			partition_value_appender.BeginRow();
			partition_value_appender.Append<int64_t>(data_file_index);
			partition_value_appender.Append<int64_t>(table_id);
			partition_value_appender.Append<int64_t>(static_cast<int64_t>(part_val.partition_column_idx));
			if (part_val.partition_value.IsNull()) {
				partition_value_appender.Append(Value());
			} else {
				partition_value_appender.Append(part_val.partition_value);
			}
			partition_value_appender.EndRow();
		}
	}

	// Explicitly close appenders
	data_file_appender.Close();
	if (visibility_appender) {
		visibility_appender->Close();
	}
	column_stats_appender.Close();
	partition_value_appender.Close();
	variant_stats_appender.Close();
}

bool DuckLakeMetadataManager::TryAppendDataFiles(DuckLakeSnapshot &commit_snapshot,
                                                 const vector<DuckLakeFileInfo> &new_files,
                                                 const vector<DuckLakeTableInfo> &new_tables) {
	if (!SupportsAppender() || new_files.empty()) {
		return false;
	}
	WriteNewDataFilesWithAppender(commit_snapshot, new_files, new_tables);
	return true;
}

static string VariantStatsTuple(idx_t data_file_index, idx_t table_id, idx_t column_id,
                                const DuckLakeVariantStatsInfo &variant_stats) {
	auto &field_stats = variant_stats.field_stats;
	return StringUtil::Format("(%d, %d, %d, %s, %s, %s, %s, %s, %s, %s, %s, %s)", data_file_index, table_id, column_id,
	                          SQLString(variant_stats.field_name), SQLString(variant_stats.shredded_type),
	                          field_stats.column_size_bytes, field_stats.value_count, field_stats.null_count,
	                          field_stats.min_val, field_stats.max_val, field_stats.contains_nan,
	                          field_stats.extra_stats);
}

string DuckLakeMetadataManager::WriteNewDataFilesSqlBatch(const vector<DuckLakeFileInfo> &new_files,
                                                          const vector<DuckLakePath> &resolved_paths,
                                                          bool supports_v1_1_metadata, bool file_events,
                                                          const DuckLakeBranchChain &chain) {
	if (new_files.empty()) {
		// LCOV_EXCL_START
		return string();
		// LCOV_EXCL_STOP
	}
	D_ASSERT(new_files.size() == resolved_paths.size());
	vector<string> data_file_values;
	vector<string> visibility_values;
	vector<string> column_stats_values;
	vector<string> variant_stats_values;
	vector<string> partition_values;

	for (idx_t i = 0; i < new_files.size(); i++) {
		auto &file = new_files[i];
		auto &path = resolved_paths[i];
		auto row_id = DuckLakeUtil::OptionalIdxOrNull(file.row_id_start);
		auto partition_id = DuckLakeUtil::OptionalIdxOrNull(file.partition_id);
		auto begin_snapshot =
		    file.begin_snapshot.IsValid() ? to_string(file.begin_snapshot.GetIndex()) : "{SNAPSHOT_ID}";
		auto data_file_index = file.id.index;
		auto table_id = file.table_id.index;
		auto encryption_key = DuckLakeUtil::EncryptionKeyLiteral(file.encryption_key);
		string partial_max = DuckLakeUtil::OptionalIdxOrNull(file.max_partial_file_snapshot);
		string footer_size = DuckLakeUtil::OptionalIdxOrNull(file.footer_size);
		string mapping = DuckLakeUtil::MappingIdOrNull(file.mapping_id);
		// the range of the file is its add event on the branch of the commit, or the two columns of the row
		string range_columns = ", " + begin_snapshot + ", NULL";
		if (file_events) {
			visibility_values.push_back(AddEventTuple(chain.BranchId(), table_id, data_file_index, begin_snapshot));
			range_columns = string();
		}
		auto data_file_value = StringUtil::Format(
		    "(%d, %d%s, NULL, %s, %s, 'parquet', %d, %d, %s, %s, %s, %s, %s, %s", data_file_index, table_id,
		    range_columns, SQLString(path.path), DuckLakeUtil::BoolLiteral(path.path_is_relative), file.row_count,
		    file.file_size_bytes, footer_size, row_id, partition_id, encryption_key, mapping, partial_max);
		if (supports_v1_1_metadata) {
			data_file_value += ", " + DuckLakeUtil::OptionalIdxOrNull(file.row_group_count);
		}
		data_file_values.push_back(data_file_value + ")");
		for (auto &raw_stats : file.column_stats) {
			auto column_stats = DuckLakeColumnStatsInfo::FromColumnStats(raw_stats.first, raw_stats.second);
			auto column_id = column_stats.column_id.index;
			auto column_stats_value = StringUtil::Format(
			    "(%d, %d, %d, %s, %s, %s, %s, %s, %s, %s", data_file_index, table_id, column_id,
			    column_stats.column_size_bytes, column_stats.value_count, column_stats.null_count, column_stats.min_val,
			    column_stats.max_val, column_stats.contains_nan, column_stats.extra_stats);
			if (supports_v1_1_metadata) {
				column_stats_value +=
				    StringUtil::Format(", %s, %s", column_stats.min_is_exact, column_stats.max_is_exact);
			}
			column_stats_values.push_back(column_stats_value + ")");
			for (auto &variant_stats : column_stats.variant_stats) {
				variant_stats_values.push_back(VariantStatsTuple(data_file_index, table_id, column_id, variant_stats));
			}
		}
		if (file.partition_id.IsValid() == file.partition_values.empty()) {
			throw InternalException("File should either not be partitioned, or have partition values");
		}
		for (auto &part_val : file.partition_values) {
			auto partition_value = DuckLakeUtil::TextLiteralOrNull(part_val.partition_value);
			partition_values.push_back(StringUtil::Format("(%d, %d, %d, %s)", data_file_index, table_id,
			                                              part_val.partition_column_idx, partition_value));
		}
	}
	return InsertValuesSql("ducklake_data_file", data_file_values) +
	       InsertValuesSql("ducklake_file_visibility", visibility_values) +
	       InsertValuesSql("ducklake_file_column_stats", column_stats_values) +
	       InsertValuesSql("ducklake_file_partition_value", partition_values) +
	       InsertValuesSql("ducklake_file_variant_stats", variant_stats_values);
}

string DuckLakeMetadataManager::GetExistingDataFilesSql(const set<DataFileIndex> &files) {
	return StringUtil::Format(
	    "SELECT data_file_id FROM {METADATA_CATALOG}.ducklake_data_file WHERE data_file_id IN (%s)",
	    GenerateIDList(files));
}

string DuckLakeMetadataManager::GetRenamedAfterSnapshotSql(const string &metadata_table_name, const string &id_name,
                                                           const set<TableIndex> &ids, bool row_visibility,
                                                           idx_t branch_id) {
	if (row_visibility) {
		// a version row born on the branch after the snapshot of the transaction
		return StringUtil::Format("SELECT t.%s FROM {METADATA_CATALOG}.%s t WHERE t.branch_id = %llu AND "
		                          "t.begin_snapshot > {SNAPSHOT_ID} AND t.%s IN (%s)",
		                          id_name, metadata_table_name, branch_id, id_name, GenerateIDList(ids));
	}
	return StringUtil::Format(
	    "SELECT %s FROM {METADATA_CATALOG}.%s WHERE begin_snapshot > {SNAPSHOT_ID} AND %s IN (%s)", id_name,
	    metadata_table_name, id_name, GenerateIDList(ids));
}

string DuckLakeMetadataManager::GetColumnsWithRecordedValuesSql(TableIndex table_id, const set<FieldIndex> &column_ids,
                                                                bool file_events) {
	auto data_files = DataFileSource(file_events, "{METADATA_CATALOG}", table_id.index);
	// a live file written before a column with a default other than NULL holds the default
	auto ids = GenerateIDList(column_ids);
	auto sql = StringUtil::Format(R"(
SELECT s.column_id
FROM {METADATA_CATALOG}.ducklake_file_column_stats s
JOIN %s f ON f.data_file_id = s.data_file_id AND f.table_id = %d AND f.end_snapshot IS NULL
WHERE s.table_id = %d AND s.column_id IN (%s) AND (s.value_count IS NULL OR s.value_count > 0)
UNION ALL
SELECT c.column_id
FROM {METADATA_CATALOG}.ducklake_column c
JOIN %s f
    ON f.table_id = c.table_id AND f.end_snapshot IS NULL
    AND COALESCE(f.partial_max, f.begin_snapshot) < c.begin_snapshot
WHERE c.table_id = %d AND c.column_id IN (%s) AND c.initial_default IS NOT NULL)",
	                              data_files, table_id.index, table_id.index, ids, data_files, table_id.index, ids);
	if (column_ids.size() == 1) {
		return sql + "\nLIMIT 1";
	}
	return "SELECT DISTINCT column_id FROM (" + sql + ")";
}

string DuckLakeMetadataManager::GetColumnsWithFileValuesSql(TableIndex table_id, const set<FieldIndex> &column_ids,
                                                            const map<FieldIndex, idx_t> &null_default_columns,
                                                            bool file_events) {
	// a file without statistics of a column holds values of it unless it was written before a NULL default column
	vector<string> column_values;
	for (auto &column_id : column_ids) {
		auto added = null_default_columns.find(column_id);
		auto values_from = added == null_default_columns.end() ? 0 : added->second;
		column_values.push_back(StringUtil::Format("(%d, %d)", column_id.index, values_from));
	}
	return StringUtil::Format(R"(
SELECT DISTINCT c.column_id
FROM (VALUES %s) c(column_id, values_from)
CROSS JOIN %s f
LEFT JOIN {METADATA_CATALOG}.ducklake_file_column_stats s
    ON s.data_file_id = f.data_file_id AND s.table_id = %d AND s.column_id = c.column_id
WHERE f.table_id = %d AND f.end_snapshot IS NULL AND CASE
    WHEN s.data_file_id IS NULL THEN COALESCE(f.partial_max, f.begin_snapshot) >= c.values_from
    ELSE s.value_count IS NULL OR s.value_count > 0
END)",
	                          StringUtil::Join(column_values, ", "),
	                          DataFileSource(file_events, "{METADATA_CATALOG}", table_id.index), table_id.index,
	                          table_id.index);
}

string DuckLakeMetadataManager::GetColumnDefaultsSql(TableIndex table_id, const set<FieldIndex> &column_ids) {
	return StringUtil::Format(R"(
SELECT column_id, begin_snapshot, initial_default IS NULL, parent_column IS NULL
FROM {METADATA_CATALOG}.ducklake_column
WHERE table_id = %d AND column_id IN (%s))",
	                          table_id.index, GenerateIDList(column_ids));
}

string DuckLakeMetadataManager::GetInlinedValuesSql(const vector<DuckLakeInlinedValueCheck> &checks,
                                                    const DuckLakeInlinedColNames &col_names, bool row_visibility) {
	// one row with the live values of every check, the checks of a table are counted in one scan
	vector<string> tables;
	vector<string> counts;
	for (idx_t check_idx = 0; check_idx < checks.size(); check_idx++) {
		auto &check = checks[check_idx];
		auto counted = check.column_name.empty() ? string("*") : SQLIdentifier::ToString(check.column_name);
		counts.push_back(StringUtil::Format("COUNT(%s) AS c%d", counted, check_idx));
		if (check_idx + 1 < checks.size() && checks[check_idx + 1].table_name == check.table_name) {
			continue;
		}
		auto rows = StringUtil::Format("SELECT * FROM %s inlined_data WHERE %s IS NULL AND %s > %d",
		                               InlinedRowSource(check.table_name, col_names, row_visibility),
		                               col_names.end_snapshot, col_names.begin_snapshot, check.flushed_up_to);
		if (counts.size() == 1) {
			if (!check.column_name.empty()) {
				rows += StringUtil::Format(" AND %s IS NOT NULL", counted);
			}
			rows += " LIMIT 1";
		}
		tables.push_back(
		    StringUtil::Format("(SELECT %s FROM (%s) r) t%d", StringUtil::Join(counts, ", "), rows, tables.size()));
		counts.clear();
	}
	return "SELECT * FROM " + StringUtil::Join(tables, ", ");
}

string DuckLakeMetadataManager::DropDataFiles(const set<DataFileIndex> &dropped_files, bool file_events,
                                              const DuckLakeBranchChain &chain) {
	return EndFiles(false, "data_file_id", dropped_files, file_events, chain);
}

string DuckLakeMetadataManager::GetDeleteCountForDataFilesSql(TableIndex table_id, const set<DataFileIndex> &file_ids,
                                                              const Identifier &inlined_deletion_table,
                                                              bool file_events, const DuckLakeBranchChain &chain) {
	auto id_list = GenerateIDList(file_ids);
	string inlined_deletions = "0";
	if (!inlined_deletion_table.empty()) {
		inlined_deletions = StringUtil::Format(R"(
(SELECT COUNT(*) FROM {METADATA_CATALOG}.%s
 WHERE file_id IN (%s)
   AND %s))",
		                                       inlined_deletion_table, id_list,
		                                       InlinedDeletionView(file_events, chain, "", "{SNAPSHOT_ID}"));
	}
	return StringUtil::Format(R"(
SELECT
  (SELECT COALESCE(SUM(delete_count), 0)
   FROM %s
   WHERE table_id = %d
     AND data_file_id IN (%s)
     AND {SNAPSHOT_ID} >= begin_snapshot
     AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL))
  +
  %s;)",
	                          DeleteFileSource(file_events, "{METADATA_CATALOG}", table_id.index), table_id.index,
	                          id_list, inlined_deletions);
}

static string ScheduledDeletionTuple(idx_t file_id, const DuckLakePath &path) {
	return StringUtil::Format("(%d, %s, %s, NOW())", file_id, SQLString(path.path),
	                          DuckLakeUtil::BoolLiteral(path.path_is_relative));
}

static string ScheduledDeletionTupleWithSize(idx_t file_id, const DuckLakePath &path, optional_idx file_size_bytes) {
	return StringUtil::Format("(%d, %s, %s, NOW(), %s)", file_id, SQLString(path.path),
	                          DuckLakeUtil::BoolLiteral(path.path_is_relative),
	                          DuckLakeUtil::OptionalIdxOrNull(file_size_bytes));
}

//! Schedules files with the size of their rows, so it runs ahead of the statements that delete those rows
static string ScheduleFilesSql(const vector<string> &scheduled_deletions, bool file_size_column, const char *file_table,
                               const char *id_column) {
	if (!file_size_column) {
		return DuckLakeMetadataManager::InsertValuesSql("ducklake_files_scheduled_for_deletion", scheduled_deletions);
	}
	return ChunkValuesStatements(scheduled_deletions, [&](const string &tuples) {
		return StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion
    (data_file_id, path, path_is_relative, schedule_start, file_size_bytes)
SELECT s.data_file_id, s.path, s.path_is_relative, s.schedule_start, f.file_size_bytes
FROM (VALUES %s) s(data_file_id, path, path_is_relative, schedule_start)
LEFT JOIN {METADATA_CATALOG}.%s f ON f.%s = s.data_file_id;
)",
		                          tuples, file_table, id_column);
	});
}

string DuckLakeMetadataManager::ReplaceMergedDataFilesSql(const vector<DuckLakeMergedDataFile> &files,
                                                          const vector<DuckLakePath> &written_paths,
                                                          const vector<DuckLakePath> &scheduled_paths,
                                                          const vector<idx_t> &scheduled_ids, idx_t fork,
                                                          idx_t offset) {
	if (written_paths.size() != files.size() || scheduled_paths.size() != files.size() ||
	    scheduled_ids.size() != files.size()) {
		throw InternalException("ReplaceMergedDataFilesSql: resolved_paths size mismatch");
	}
	string batch_query;
	vector<string> scheduled_deletions;
	vector<string> variant_stats_values;
	for (idx_t i = 0; i < files.size(); i++) {
		auto &written_file = files[i].rewritten;
		auto data_file_index = files[i].data_file_id.index;
		// the sizes of the columns and the shredded fields of a variant are those of the new file
		string column_sizes;
		for (auto &raw_stats : written_file.column_stats) {
			auto column_stats = DuckLakeColumnStatsInfo::FromColumnStats(raw_stats.first, raw_stats.second);
			auto column_id = column_stats.column_id.index;
			column_sizes += StringUtil::Format(" WHEN %d THEN %s", column_id, column_stats.column_size_bytes);
			if (files[i].variant_columns.find(column_id) == files[i].variant_columns.end()) {
				continue;
			}
			for (auto &variant_stats : column_stats.variant_stats) {
				variant_stats_values.push_back(
				    VariantStatsTuple(data_file_index, files[i].table_id.index, column_id, variant_stats));
			}
		}
		if (!column_sizes.empty()) {
			batch_query += StringUtil::Format(
			    "UPDATE {METADATA_CATALOG}.ducklake_file_column_stats SET column_size_bytes = CASE column_id%s ELSE "
			    "column_size_bytes END WHERE data_file_id = %llu;\n",
			    column_sizes, data_file_index);
		}
		if (!files[i].variant_columns.empty()) {
			batch_query += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.ducklake_file_variant_stats WHERE "
			                                  "data_file_id = %llu AND column_id IN (%s);\n",
			                                  data_file_index, GenerateIDList(files[i].variant_columns));
		}
		auto footer_size = written_file.footer_size.IsValid() ? to_string(written_file.footer_size.GetIndex()) : "NULL";
		auto row_group_count =
		    written_file.row_group_count.IsValid() ? to_string(written_file.row_group_count.GetIndex()) : "NULL";
		// the row keeps its id, so every row that names the file stays as it is
		batch_query += StringUtil::Format(
		    "UPDATE {METADATA_CATALOG}.ducklake_data_file SET path = %s, path_is_relative = %s, file_size_bytes = "
		    "%llu, footer_size = %s, row_group_count = %s, partial_max = CASE WHEN partial_max > %llu THEN "
		    "partial_max + %llu ELSE partial_max END WHERE data_file_id = %llu;\n",
		    SQLString(written_paths[i].path), DuckLakeUtil::BoolLiteral(written_paths[i].path_is_relative),
		    written_file.file_size_bytes, footer_size, row_group_count, fork, offset, files[i].data_file_id.index);
		// merging needs branches, so the catalog always records sizes here. The row now holds the new file's
		// size, so we take the old one from the merge rather than joining like ScheduleFilesSql does.
		scheduled_deletions.push_back(
		    ScheduledDeletionTupleWithSize(scheduled_ids[i], scheduled_paths[i], files[i].file_size_bytes));
	}
	return batch_query + InsertValuesSql("ducklake_file_variant_stats", variant_stats_values) +
	       InsertValuesSql("ducklake_files_scheduled_for_deletion", scheduled_deletions);
}

//! Deletes the rows of the delete files, and their events where the catalog keeps them
static string DeleteDeleteFilesSql(const string &id_list, bool file_events) {
	vector<string> tables_to_delete_from {"ducklake_delete_file"};
	if (file_events) {
		tables_to_delete_from.push_back("ducklake_delete_file_visibility");
	}
	string query;
	for (auto &delete_from_tbl : tables_to_delete_from) {
		query += StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE delete_file_id IN (%s);
)",
		                            delete_from_tbl, id_list);
	}
	return query;
}

string
DuckLakeMetadataManager::DeleteOverwrittenDeleteFiles(const vector<DuckLakeOverwrittenDeleteFile> &overwritten_files,
                                                      const vector<DuckLakePath> &resolved_paths, bool file_events) {
	if (overwritten_files.empty()) {
		return {};
	}
	if (resolved_paths.size() != overwritten_files.size()) {
		throw InternalException("DeleteOverwrittenDeleteFiles: resolved_paths size mismatch");
	}
	vector<DataFileIndex> deleted_file_ids;
	vector<string> scheduled_deletions;
	for (idx_t i = 0; i < overwritten_files.size(); ++i) {
		auto &file = overwritten_files[i];
		deleted_file_ids.push_back(file.delete_file_id);
		scheduled_deletions.push_back(ScheduledDeletionTuple(file.delete_file_id.index, resolved_paths[i]));
	}
	auto id_list = GenerateIDList(deleted_file_ids);
	return ScheduleFilesSql(scheduled_deletions, file_events, "ducklake_delete_file", "delete_file_id") +
	       DeleteDeleteFilesSql(id_list, file_events);
}

//! The tables that hold the row of a data file, its statistics and its partition values
static vector<string> DataFileTables() {
	return {"ducklake_data_file", "ducklake_file_column_stats", "ducklake_file_variant_stats",
	        "ducklake_file_partition_value"};
}

string DuckLakeMetadataManager::DropBranchFiles(const DuckLakeBranchFiles &files,
                                                const vector<DuckLakePath> &data_file_paths,
                                                const vector<DuckLakePath> &delete_file_paths) {
	if (data_file_paths.size() != files.data_files.size() || delete_file_paths.size() != files.delete_files.size()) {
		throw InternalException("DropBranchFiles: resolved_paths size mismatch");
	}
	string batch_query;
	auto delete_rows = [&](const vector<DuckLakeBranchFile> &listed, const vector<DuckLakePath> &paths,
	                       const string &id_column, const vector<string> &tables) {
		if (listed.empty()) {
			return;
		}
		vector<DataFileIndex> file_ids;
		vector<string> scheduled_deletions;
		for (idx_t i = 0; i < listed.size(); i++) {
			file_ids.push_back(listed[i].id);
			scheduled_deletions.push_back(ScheduledDeletionTuple(listed[i].id.index, paths[i]));
		}
		auto id_list = GenerateIDList(file_ids);
		// a catalog with branches always has the size column, and the size comes from the rows we delete below
		batch_query += ScheduleFilesSql(scheduled_deletions, true, tables[0].c_str(), id_column.c_str());
		for (auto &table : tables) {
			batch_query +=
			    StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE %s IN (%s);\n", table, id_column, id_list);
		}
	};
	// the events of these files are of dropped branches, the deletes of the drop by branch took them
	delete_rows(files.data_files, data_file_paths, "data_file_id", DataFileTables());
	delete_rows(files.delete_files, delete_file_paths, "delete_file_id", {"ducklake_delete_file"});
	return batch_query;
}

string DuckLakeMetadataManager::WriteNewDeleteFiles(const vector<DuckLakeDeleteFileInfo> &new_files,
                                                    const vector<DuckLakePath> &resolved_paths,
                                                    bool write_row_group_count, bool file_events,
                                                    const DuckLakeBranchChain &chain) {
	if (new_files.empty()) {
		return {};
	}
	if (resolved_paths.size() != new_files.size()) {
		throw InternalException("WriteNewDeleteFiles: resolved_paths size mismatch");
	}
	vector<string> delete_file_values;
	vector<string> visibility_values;
	for (idx_t i = 0; i < new_files.size(); ++i) {
		auto &file = new_files[i];
		auto &path = resolved_paths[i];
		auto delete_file_index = file.id.index;
		auto table_id = file.table_id.index;
		auto data_file_index = file.data_file_id.index;
		auto encryption_key = DuckLakeUtil::EncryptionKeyLiteral(file.encryption_key);
		// Use explicit begin_snapshot if set (for flush operations), otherwise use commit snapshot
		string begin_snapshot_str =
		    file.begin_snapshot.IsValid() ? std::to_string(file.begin_snapshot.GetIndex()) : "{SNAPSHOT_ID}";
		string partial_max = DuckLakeUtil::OptionalIdxOrNull(file.max_snapshot);
		string range_columns = ", " + begin_snapshot_str + ", NULL, ";
		if (file_events) {
			visibility_values.push_back(
			    AddEventTuple(chain.BranchId(), table_id, delete_file_index, begin_snapshot_str));
			range_columns = ",";
		}
		auto delete_file_value = StringUtil::Format(
		    "(%d, %d%s %d, %s, %s, %s, %d, %d, %d, %s, %s", delete_file_index, table_id, range_columns, data_file_index,
		    SQLString(path.path), DuckLakeUtil::BoolLiteral(path.path_is_relative),
		    SQLString(DeleteFileFormatToString(file.format)), file.delete_count, file.file_size_bytes, file.footer_size,
		    encryption_key, partial_max);
		if (write_row_group_count) {
			delete_file_value += ", " + DuckLakeUtil::OptionalIdxOrNull(file.row_group_count);
		}
		delete_file_values.push_back(delete_file_value + ")");
	}
	return InsertValuesSql("ducklake_delete_file", delete_file_values) +
	       InsertValuesSql("ducklake_delete_file_visibility", visibility_values);
}

vector<DuckLakeColumnMappingInfo> DuckLakeMetadataManager::GetColumnMappings(optional_idx start_from) {
	string filter;
	if (start_from.IsValid()) {
		filter = "WHERE mapping_id >= " + to_string(start_from.GetIndex());
	}
	return GetColumnMappingsWhere(filter);
}

vector<DuckLakeColumnMappingInfo> DuckLakeMetadataManager::GetColumnMappings(const set<idx_t> &mapping_ids) {
	if (mapping_ids.empty()) {
		return {};
	}
	return GetColumnMappingsWhere("WHERE mapping_id IN (" + GenerateIDList(mapping_ids) + ")");
}

vector<DuckLakeColumnMappingInfo> DuckLakeMetadataManager::GetColumnMappingsWhere(const string &filter) {
	auto result = Query(StringUtil::Format(R"(
SELECT mapping_id, table_id, type, column_id, source_name, target_field_id, parent_column, is_partition
FROM {METADATA_CATALOG}.ducklake_column_mapping
JOIN {METADATA_CATALOG}.ducklake_name_mapping USING (mapping_id)
%s
ORDER BY mapping_id ASC, parent_column ASC NULLS FIRST
)",
	                                       filter));
	vector<DuckLakeColumnMappingInfo> column_maps;
	for (auto &row : *result) {
		MappingIndex mapping_id(row.GetValue<idx_t>(0));
		if (column_maps.empty() || column_maps.back().mapping_id != mapping_id) {
			DuckLakeColumnMappingInfo mapping_info;
			mapping_info.mapping_id = mapping_id;
			mapping_info.table_id = TableIndex(row.GetValue<idx_t>(1));
			mapping_info.map_type = row.GetValue<string>(2);
			column_maps.push_back(std::move(mapping_info));
		}
		auto &mapping_info = column_maps.back();
		DuckLakeNameMapColumnInfo name_map_column;
		name_map_column.column_id = row.GetValue<idx_t>(3);
		name_map_column.source_name = row.GetValue<string>(4);
		name_map_column.target_field_id = FieldIndex(row.GetValue<idx_t>(5));
		name_map_column.parent_column = OptIdx(row, 6);
		name_map_column.hive_partition = row.GetValue<bool>(7);
		mapping_info.map_columns.push_back(std::move(name_map_column));
	}
	return column_maps;
}

string DuckLakeMetadataManager::WriteNewColumnMappings(const vector<DuckLakeColumnMappingInfo> &new_column_mappings) {
	vector<string> column_mapping_values;
	vector<string> name_map_values;
	for (auto &column_mapping : new_column_mappings) {
		column_mapping_values.push_back(StringUtil::Format("(%d, %d, %s)", column_mapping.mapping_id.index,
		                                                   column_mapping.table_id.index,
		                                                   SQLString(column_mapping.map_type)));
		for (auto &name_map_column : column_mapping.map_columns) {
			name_map_values.push_back(StringUtil::Format(
			    "(%d, %d, %s, %d, %s, %s)", column_mapping.mapping_id.index, name_map_column.column_id,
			    SQLString(name_map_column.source_name), name_map_column.target_field_id.index,
			    DuckLakeUtil::OptionalIdxOrNull(name_map_column.parent_column),
			    DuckLakeUtil::BoolLiteral(name_map_column.hive_partition)));
		}
	}
	return InsertValuesSql("ducklake_column_mapping", column_mapping_values) +
	       InsertValuesSql("ducklake_name_mapping", name_map_values);
}

string DuckLakeMetadataManager::InsertSnapshotSql(bool write_branch_id) {
	if (!write_branch_id) {
		return "INSERT INTO {METADATA_CATALOG}.ducklake_snapshot VALUES ({SNAPSHOT_ID}, {SNAPSHOT_TIME}, "
		       "{SCHEMA_VERSION}, {NEXT_CATALOG_ID}, {NEXT_FILE_ID});";
	}
	// the primary key gates concurrent commits, from 2.0 on the key of a head is (branch_id, snapshot_id)
	return "INSERT INTO {METADATA_CATALOG}.ducklake_snapshot (snapshot_id, snapshot_time, schema_version, "
	       "next_catalog_id, next_file_id, branch_id) VALUES ({SNAPSHOT_ID}, {SNAPSHOT_TIME}, {SCHEMA_VERSION}, "
	       "{NEXT_CATALOG_ID}, {NEXT_FILE_ID}, {BRANCH_ID});";
}

string DuckLakeMetadataManager::WriteSnapshotChangesSql(const SnapshotChangeInfo &change_info,
                                                        const DuckLakeSnapshotCommit &commit_info,
                                                        bool write_branch_id) {
	if (!write_branch_id) {
		return StringUtil::Format(
		    R"(INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes VALUES ({SNAPSHOT_ID}, %s, %s, %s, %s);)",
		    SQLStringOrNull(change_info.changes_made), DuckLakeUtil::TextLiteralOrNull(commit_info.author),
		    DuckLakeUtil::TextLiteralOrNull(commit_info.commit_message),
		    DuckLakeUtil::TextLiteralOrNull(commit_info.commit_extra_info));
	}
	// the row names its branch, a backend may drop the default of the column
	return StringUtil::Format("INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_changes (snapshot_id, changes_made, "
	                          "author, commit_message, commit_extra_info, branch_id) VALUES ({SNAPSHOT_ID}, %s, %s, "
	                          "%s, %s, {BRANCH_ID});",
	                          SQLStringOrNull(change_info.changes_made),
	                          DuckLakeUtil::TextLiteralOrNull(commit_info.author),
	                          DuckLakeUtil::TextLiteralOrNull(commit_info.commit_message),
	                          DuckLakeUtil::TextLiteralOrNull(commit_info.commit_extra_info));
}

string DuckLakeMetadataManager::SnapshotAndStatsAndChangesQuery(bool include_exactness, bool branch_aware,
                                                                const string &head_predicate, idx_t commit_branch_id) {
	// both UNION arms must stay column-aligned - extend them together
	string snapshot_arm_padding;
	string stats_arm_columns;
	if (include_exactness) {
		snapshot_arm_padding = ",\n    NULL AS min_is_exact,\n    NULL AS max_is_exact";
		stats_arm_columns = ",\n    min_is_exact,\n    max_is_exact";
	}
	// from 2.0 on the conflict read selects the head of the commit lineage as the head read does
	string changes_filter = "c.snapshot_id > {SNAPSHOT_ID}";
	string snapshot_arm_tail = R"(
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE snapshot_id = (
        SELECT MAX(snapshot_id)
        FROM {METADATA_CATALOG}.ducklake_snapshot))";
	if (branch_aware) {
		changes_filter = StringUtil::Format("c.snapshot_id > {SNAPSHOT_ID} AND c.branch_id = %llu", commit_branch_id);
		snapshot_arm_tail = StringUtil::Format(R"(
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE (%s) AND %s)",
		                                       head_predicate, HeadSnapshotFilter(head_predicate));
	}
	return R"(
SELECT
    snapshot_id,
    schema_version,
    next_catalog_id,
    next_file_id,
    COALESCE((
            SELECT STRING_AGG(changes_made, ',')
            FROM {METADATA_CATALOG}.ducklake_snapshot_changes c
            WHERE )" +
	       changes_filter + R"(
            ),'') AS changes,
    NULL AS table_id,
    NULL AS column_id,
    NULL AS record_count,
    NULL AS next_row_id,
    NULL AS file_size_bytes,
    NULL AS contains_null,
    NULL AS contains_nan,
    NULL AS min_value,
    NULL AS max_value,
    NULL AS extra_stats)" +
	       snapshot_arm_padding + snapshot_arm_tail + R"(
UNION ALL
SELECT
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    table_id,
    column_id,
    record_count,
    next_row_id,
    file_size_bytes,
    contains_null,
    contains_nan,
    min_value,
    max_value,
    extra_stats)" +
	       stats_arm_columns + R"(
FROM {METADATA_CATALOG}.ducklake_table_stats
LEFT JOIN {METADATA_CATALOG}.ducklake_table_column_stats
    USING (table_id)
ORDER BY table_id ASC NULLS FIRST;
	)";
}

SnapshotChangeInfo DuckLakeMetadataManager::ParseSnapshotAndStatsAndChanges(QueryResult &result,
                                                                            SnapshotAndStats &current_snapshot,
                                                                            const DuckLakeBranchChain &chain) {
	SnapshotChangeInfo change_info;
	bool has_exactness = ResultHasColumn(result, "min_is_exact");
	bool first_row = true;
	for (auto &row : result) {
		if (first_row) {
			if (chain.OnBranch() && !row.IsNull(5)) {
				// a stats row comes first when the lineage of the branch holds no snapshot, the head stays unset
				return change_info;
			}
			current_snapshot.snapshot.snapshot_id = row.GetValue<idx_t>(0);
			current_snapshot.snapshot.schema_version = row.GetValue<idx_t>(1);
			current_snapshot.snapshot.next_catalog_id = row.GetValue<idx_t>(2);
			current_snapshot.snapshot.next_file_id = row.GetValue<idx_t>(3);
			change_info.changes_made = row.GetValue<string>(4);
		} else {
			TransformGlobalStatsRow(row, current_snapshot.stats, 5, has_exactness);
		}
		first_row = false;
	}
	return change_info;
}

string DuckLakeMetadataManager::GetSnapshotAndStatsAndChangesQuery(DuckLakeSnapshot, bool include_exactness) const {
	auto &catalog = transaction.GetCatalog();
	return SnapshotAndStatsAndChangesQuery(include_exactness, catalog.SupportsBranching(),
	                                       catalog.AttachedChain().Predicate(""), catalog.AttachedBranchId());
}

SnapshotChangeInfo DuckLakeMetadataManager::GetSnapshotAndStatsAndChanges(
    SnapshotAndStats &current_snapshot, const std::function<unique_ptr<QueryResult>(string)> &executor,
    const string &query, bool file_events, const DuckLakeBranchChain &chain) {
	auto result = executor(query);
	auto change_info = ParseSnapshotAndStatsAndChanges(*result, current_snapshot, chain);
	FillMissingTableSizes(current_snapshot.stats, executor, DataFileSource(file_events, "{METADATA_CATALOG}"));
	return change_info;
}

unique_ptr<DuckLakeSnapshot> DuckLakeMetadataManager::ParseSnapshot(QueryResult &result,
                                                                    optional_ptr<string> catalog_version) {
	unique_ptr<DuckLakeSnapshot> snapshot;
	for (auto &row : result) {
		if (snapshot) {
			throw InvalidInputException("Corrupt DuckLake - multiple snapshots returned from database");
		}
		auto snapshot_id = row.GetValue<idx_t>(0);
		auto schema_version = row.GetValue<idx_t>(1);
		auto next_catalog_id = row.GetValue<idx_t>(2);
		auto next_file_id = row.GetValue<idx_t>(3);
		snapshot = make_uniq<DuckLakeSnapshot>(snapshot_id, schema_version, next_catalog_id, next_file_id);
		if (catalog_version && result.ColumnCount() > 4 && !row.IsNull(4)) {
			*catalog_version = row.GetValue<string>(4);
		}
		if (result.ColumnCount() > 5 && !row.IsNull(5)) {
			snapshot->branch_id = row.GetValue<idx_t>(5);
		}
	}
	return snapshot;
}

string DuckLakeMetadataManager::LatestSnapshotQuery() {
	return R"(SELECT snapshot_id, schema_version, next_catalog_id, next_file_id,
(SELECT MAX(value) FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = 'version')
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot);)";
}

string DuckLakeMetadataManager::HeadSnapshotFilter(const string &head_predicate) {
	// MAX is the head, the ids of a chain are unique
	return StringUtil::Format(
	    "snapshot_id = (SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot WHERE %s)", head_predicate);
}

string DuckLakeMetadataManager::HeadSnapshotQuery(const string &head_predicate) {
	return StringUtil::Format(R"(SELECT snapshot_id, schema_version, next_catalog_id, next_file_id,
(SELECT MAX(value) FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = 'version'), branch_id
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE (%s) AND %s;)",
	                          head_predicate, HeadSnapshotFilter(head_predicate));
}

string DuckLakeMetadataManager::BranchLineageFilter(const string &prefix) const {
	return BranchLineageFilter(transaction.GetCatalog().AttachedChain(), prefix);
}

string DuckLakeMetadataManager::BranchLineageFilter(const DuckLakeBranchChain &chain, const string &prefix) const {
	if (!transaction.GetCatalog().SupportsBranching()) {
		return string();
	}
	return " AND (" + chain.Predicate(prefix) + ")";
}

string DuckLakeMetadataManager::SchemaVersionsLineageFilter(const string &prefix) const {
	auto &catalog = transaction.GetCatalog();
	if (!catalog.SupportsBranching()) {
		return string();
	}
	return " AND " + VersionRowsInLineage(catalog.AttachedChain(), prefix);
}

string DuckLakeMetadataManager::GetLatestSnapshotQuery(const DuckLakeBranchChain &chain) const {
	auto &catalog = transaction.GetCatalog();
	if (!catalog.SupportsBranching()) {
		return LatestSnapshotQuery();
	}
	return HeadSnapshotQuery(chain.Predicate(""));
}

string DuckLakeMetadataManager::MainSnapshotFilter() const {
	return transaction.GetCatalog().SupportsBranching() ? " AND branch_id = 0" : string();
}

string DuckLakeMetadataManager::AttachedSnapshotFilter() const {
	auto &catalog = transaction.GetCatalog();
	return catalog.SupportsBranching() ? StringUtil::Format(" AND branch_id = %llu", catalog.AttachedBranchId())
	                                   : string();
}

string DuckLakeMetadataManager::OwnSegmentFilter(const string &begin_segment) const {
	auto &chain = transaction.GetCatalog().AttachedChain();
	if (!chain.OnBranch()) {
		return string();
	}
	// the files of the parents belong to their segments
	return StringUtil::Format(" AND %s = %llu", begin_segment, chain.Segments().size() - 1);
}

unique_ptr<DuckLakeSnapshot> DuckLakeMetadataManager::GetHeadSnapshot(const DuckLakeBranchChain &chain) {
	auto result = Query(GetLatestSnapshotQuery(chain));
	result->ThrowIfError("Failed to query the head snapshot of a branch for DuckLake: ");
	return ParseSnapshot(*result);
}

//! The select list and the join a pick or a revert reads a commit with, its changes row as c, its snapshot row as s
static constexpr const char *PICKED_COMMIT_COLUMNS =
    R"(c.changes_made, c.author, c.commit_message, c.commit_extra_info,
       s.snapshot_id, s.schema_version, s.next_catalog_id, s.next_file_id
FROM {METADATA_CATALOG}.ducklake_snapshot_changes c
LEFT JOIN {METADATA_CATALOG}.ducklake_snapshot s ON s.branch_id = c.branch_id AND s.snapshot_id = c.snapshot_id)";

//! Reads the columns of that select list into a commit, the first of them stands at the given column of the row
static void ReadPickedCommitRow(const QueryResultRow &row, idx_t col, DuckLakePickedCommit &commit) {
	if (!row.IsNull(col)) {
		commit.changes_made = row.GetValue<string>(col);
	}
	commit.commit_info.author = row.GetBaseValue(col + 1);
	commit.commit_info.commit_message = row.GetBaseValue(col + 2);
	commit.commit_info.commit_extra_info = row.GetBaseValue(col + 3);
	// an expiry removes the snapshot row of a commit and keeps its changes row
	commit.snapshot_expired = row.IsNull(col + 4);
	if (!commit.snapshot_expired) {
		commit.snapshot.schema_version = row.GetValue<idx_t>(col + 5);
		commit.snapshot.next_catalog_id = row.GetValue<idx_t>(col + 6);
		commit.snapshot.next_file_id = row.GetValue<idx_t>(col + 7);
	}
}

bool DuckLakeMetadataManager::ReadPickedCommit(DuckLakePickedCommit &commit) {
	auto result =
	    Query(StringUtil::Format(R"(
SELECT %s
WHERE c.branch_id = %llu AND c.snapshot_id = %llu;)",
	                             PICKED_COMMIT_COLUMNS, commit.snapshot.branch_id, commit.snapshot.snapshot_id));
	result->ThrowIfError(StringUtil::Format("Failed to read the commit of a %s from DuckLake: ", commit.Operation()));
	bool found = false;
	for (auto &row : *result) {
		found = true;
		ReadPickedCommitRow(row, 0, commit);
	}
	return found;
}

map<idx_t, DuckLakePickedCommit> DuckLakeMetadataManager::ReadPickedCommits(const DuckLakePickedCommit &commit,
                                                                            idx_t first_snapshot_id,
                                                                            idx_t last_snapshot_id) {
	auto result = Query(StringUtil::Format(R"(
SELECT c.snapshot_id, c.branch_id, %s
WHERE c.snapshot_id >= %llu AND c.snapshot_id <= %llu%s
ORDER BY c.snapshot_id ASC;)",
	                                       PICKED_COMMIT_COLUMNS, first_snapshot_id, last_snapshot_id,
	                                       BranchLineageFilter(commit.chain, "c")));
	result->ThrowIfError(StringUtil::Format("Failed to read the commits of a %s from DuckLake: ", commit.Operation()));
	map<idx_t, DuckLakePickedCommit> commits;
	for (auto &row : *result) {
		// a commit of the call under the branch that owns it, with the direction, the name and the chain of the call
		DuckLakePickedCommit read;
		read.revert = commit.revert;
		read.branch_name = commit.branch_name;
		read.chain = commit.chain;
		read.snapshot.snapshot_id = row.GetValue<idx_t>(0);
		read.snapshot.branch_id = row.GetValue<idx_t>(1);
		if (read.snapshot.snapshot_id > 0) {
			read.previous_branch_id = commit.chain.OwnerOf(read.snapshot.snapshot_id - 1);
		}
		ReadPickedCommitRow(row, 2, read);
		commits.emplace(read.snapshot.snapshot_id, std::move(read));
	}
	return commits;
}

//! Whether DuckDB 1.3.0 to 1.3.2 or, unless asked for these alone, 1.4.0 to 1.4.5 created the lake
static bool CreatedByOldRelease(const DuckLakeCatalog &catalog, bool only_1_3 = false) {
	static const unordered_set<string> SOURCES_1_3 {"DuckDB 71c5c07cdd", "DuckDB 2063dda3e6", "DuckDB 0b83e5d2f6"};
	static const unordered_set<string> SOURCES_1_4 {"DuckDB b8a06e4a22", "DuckDB b390a7c376", "DuckDB 68d7555f68",
	                                                "DuckDB d1dc88f950", "DuckDB 6ddac802ff", "DuckDB f31be57c18"};
	auto created_by = catalog.GetConfigOption<string>("created_by", {}, "");
	return SOURCES_1_3.count(created_by) > 0 || (!only_1_3 && SOURCES_1_4.count(created_by) > 0);
}

map<idx_t, SnapshotChangeInformation>
DuckLakeMetadataManager::ReadRevertsAndCompactions(const DuckLakePickedCommit &commit, idx_t last_snapshot_id) {
	auto snapshot_id = commit.snapshot.snapshot_id;
	auto result = Query(StringUtil::Format(R"(
SELECT snapshot_id, COALESCE(changes_made, ''), previous_id
FROM (SELECT snapshot_id, changes_made, LAG(snapshot_id) OVER (ORDER BY snapshot_id) AS previous_id
	FROM {METADATA_CATALOG}.ducklake_snapshot_changes WHERE snapshot_id <= %llu%s) lineage_changes
WHERE (snapshot_id > %llu AND previous_id < snapshot_id - 1) OR changes_made LIKE '%%reverted_snapshot:%%'
	OR changes_made LIKE '%%compacted_table:%%';)",
	                                       last_snapshot_id, BranchLineageFilter(commit.chain), snapshot_id));
	result->ThrowIfError("Failed to read the reverts and the compactions from DuckLake: ");
	map<idx_t, SnapshotChangeInformation> changes;
	for (auto &row : *result) {
		auto other_id = row.GetValue<idx_t>(0);
		if (other_id > snapshot_id && row.GetValue<idx_t>(2) + 1 != other_id &&
		    CreatedByOldRelease(transaction.GetCatalog())) {
			// an expiry ahead of version 2.0 removed the changes of its snapshot
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit,
			    StringUtil::Format("the changes of snapshot %d are gone with its expiry, it can have compacted a table",
			                       other_id - 1));
		}
		// the quoted names of the changes are parsed, so a table name cannot spoof a kind
		changes.emplace(other_id, SnapshotChangeInformation::ParseChangesMade(row.GetValue<string>(1)));
	}
	return changes;
}

bool DuckLakeMetadataManager::CanPrecedeOldFlush(const DuckLakePickedCommit &commit, TableIndex table_id, bool listed) {
	// DuckDB 1.4 lists the changes of inlined rows by kinds of their own
	if (!CreatedByOldRelease(transaction.GetCatalog(), !listed)) {
		return false;
	}
	// DuckDB 1.4 opens no catalog that a later release wrote to, it uses none of these names and counts no row groups
	auto marks = "SELECT 1 FROM {METADATA_CATALOG}.ducklake_snapshot_changes WHERE " +
	             ChainView(commit.chain, "", "snapshot_id", "{SNAPSHOT_ID}") +
	             R"( AND regexp_matches(regexp_replace(changes_made, '"[^"]*"', '', 'g'),
	'inline_flush|merge_adjacent|rewrite_delete')
UNION ALL SELECT 1 FROM {METADATA_CATALOG}.ducklake_data_file
	WHERE row_group_count IS NOT NULL AND data_file_id < {NEXT_FILE_ID}
UNION ALL SELECT 1 FROM {METADATA_CATALOG}.ducklake_delete_file
	WHERE row_group_count IS NOT NULL AND delete_file_id < {NEXT_FILE_ID})";
	if (!listed) {
		// DuckDB 1.3 lists no change of inlined rows as one, its clock counts whole milliseconds
		marks += "\nUNION ALL SELECT 1 FROM {METADATA_CATALOG}.ducklake_snapshot WHERE " +
		         ChainView(commit.chain, "", "snapshot_id", "{SNAPSHOT_ID}") +
		         " AND snapshot_id = {SNAPSHOT_ID} AND epoch_us(snapshot_time::TIMESTAMPTZ) % 1000 <> 0";
	}
	// the migration to 2.0 keeps no inlined data table
	vector<Identifier> inlined_tables {"ducklake_inlined_data_tables"};
	// DuckDB 1.4 inlines no deletion of a row in a file
	auto file_deletions = GetInlinedDeletionTableName(table_id, commit.snapshot, false);
	if (!file_deletions.empty()) {
		inlined_tables.push_back(file_deletions);
	}
	for (auto &inlined_table : inlined_tables) {
		marks += StringUtil::Format("\nUNION ALL SELECT 1 FROM {METADATA_CATALOG}.%s WHERE %s", inlined_table,
		                            ChainView(commit.chain, "", "begin_snapshot", "{SNAPSHOT_ID}"));
	}
	auto result = Query(commit.snapshot, "SELECT EXISTS (" + marks + ");");
	result->ThrowIfError("Failed to look for the marks of later releases in DuckLake: ");
	return !result->Fetch()->GetValue(0, 0).GetValue<bool>();
}

map<idx_t, DuckLakeColumnRow> DuckLakeMetadataManager::GetTableColumnRows(TableIndex table_id,
                                                                          DuckLakeSnapshot snapshot,
                                                                          const DuckLakeBranchChain &chain) {
	auto row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	auto result = Query(snapshot, GetTableColumnSchemaSql(table_id, row_visibility, chain, true));
	result->ThrowIfError("Failed to read the columns of a table from DuckLake: ");
	map<idx_t, DuckLakeColumnRow> columns;
	for (auto &row : *result) {
		DuckLakeColumnRow column;
		column.name = row.GetValue<Identifier>(1);
		column.type = DuckLakeTypes::FromString(row.GetValue<string>(2));
		column.parent_column = OptIdx(row, 3);
		if (!row.IsNull(4) && !DuckLakeTypes::IsNested(column.type)) {
			// the catalog stores the default as text and casts it to the type of a column that holds no fields
			column.initial_default = Value(row.GetValue<string>(4)).DefaultCastAs(column.type);
		}
		columns.emplace(row.GetValue<idx_t>(0), std::move(column));
	}
	return columns;
}

unique_ptr<DuckLakeSnapshot> DuckLakeMetadataManager::GetSnapshot() {
	auto result = Query(GetLatestSnapshotQuery(transaction.GetCatalog().AttachedChain()));
	result->ThrowIfError("Failed to query most recent snapshot for DuckLake: ");
	string catalog_version;
	auto snapshot = ParseSnapshot(*result, &catalog_version);
	auto &catalog = transaction.GetCatalog();
	if (catalog.OnBranch()) {
		// the branches are listed behind the head read, a row found now was there when the head was read
		catalog.VerifyAttachedBranch(LoadBranches());
	}
	if (!snapshot) {
		throw InvalidInputException("No snapshot found in DuckLake");
	}
	auto attached_version = DuckLakeVersionToString(transaction.GetCatalog().GetDuckLakeVersion());
	if (!catalog_version.empty() && catalog_version != attached_version) {
		throw InvalidInputException("The catalog was migrated by another connection from version %s to %s, reattach "
		                            "to pick up the new version",
		                            attached_version, catalog_version);
	}
	return snapshot;
}

unique_ptr<DuckLakeSnapshot> DuckLakeMetadataManager::FindSnapshot(const BoundAtClause &at_clause, SnapshotBound bound,
                                                                   idx_t newest_snapshot_id,
                                                                   const DuckLakeBranchChain &chain) {
	auto &unit = at_clause.Unit();
	auto &val = at_clause.GetValue();
	DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(val);
	unique_ptr<QueryResult> result;
	const string timestamp_order = bound == SnapshotBound::LOWER_BOUND ? "ASC" : "DESC";
	const string timestamp_condition = bound == SnapshotBound::LOWER_BOUND ? ">" : "<";
	const string visible_condition = StringUtil::Format(" AND snapshot_id <= %llu", newest_snapshot_id);
	auto lineage_condition = BranchLineageFilter(chain);
	// the version column of the head query is not read here, the branch follows it
	string snapshot_columns = "snapshot_id, schema_version, next_catalog_id, next_file_id";
	if (transaction.GetCatalog().SupportsBranching()) {
		snapshot_columns += ", NULL, branch_id";
	}
	if (unit == "version") {
		result = Query(StringUtil::Format(R"(
SELECT %s
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE snapshot_id = %llu%s%s;)",
		                                  snapshot_columns, ResolveSnapshotVersion(val, newest_snapshot_id),
		                                  visible_condition, lineage_condition));
	} else if (unit == "timestamp") {
		auto timestamp = val.CastAs(*transaction.GetConnection().context, LogicalType::TIMESTAMP_TZ);
		auto current_time = timestamp_tz_t(Timestamp::GetCurrentTimestamp());
		if (!timestamp.IsNull() && timestamp.GetValue<timestamp_tz_t>() > current_time) {
			throw InvalidInputException("Cannot time travel to a future timestamp: %s", val.ToString());
		}
		result = Query(StringUtil::Format(
		    R"(
SELECT %s
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE snapshot_id = (
	SELECT snapshot_id
	FROM {METADATA_CATALOG}.ducklake_snapshot
	WHERE snapshot_time::TIMESTAMPTZ %s= %s%s%s
	ORDER BY snapshot_time::TIMESTAMPTZ %s, snapshot_id %s
	LIMIT 1)%s;)",
		    snapshot_columns, timestamp_condition, timestamp.DefaultCastAs(LogicalType::VARCHAR).ToSQLString(),
		    visible_condition, lineage_condition, timestamp_order, timestamp_order, lineage_condition));
	} else {
		throw InvalidInputException("Unsupported AT clause unit - %s", unit);
	}
	result->ThrowIfError(StringUtil::Format("Failed to query snapshot at %s %s for DuckLake: ",
	                                        StringUtil::Lower(unit.GetIdentifierName()), val.ToString()));
	return ParseSnapshot(*result);
}

unique_ptr<DuckLakeSnapshot> DuckLakeMetadataManager::GetSnapshot(BoundAtClause &at_clause, SnapshotBound bound,
                                                                  idx_t newest_snapshot_id,
                                                                  optional_ptr<ClientContext>) {
	auto snapshot = FindSnapshot(at_clause, bound, newest_snapshot_id, transaction.GetCatalog().AttachedChain());
	if (!snapshot && bound == SnapshotBound::LOWER_BOUND && at_clause.Unit() == "timestamp") {
		// nothing was committed since the timestamp, so changes from it start after the newest snapshot
		BoundAtClause newest_clause(Identifier("version"), Value::UBIGINT(newest_snapshot_id));
		snapshot = GetSnapshot(newest_clause, bound, newest_snapshot_id);
		snapshot->snapshot_id++;
	}
	if (!snapshot) {
		ThrowSnapshotNotFound(at_clause);
	}
	return snapshot;
}

void DuckLakeMetadataManager::ThrowSnapshotNotFound(const BoundAtClause &at_clause) {
	throw InvalidInputException("No snapshot found at %s %s", StringUtil::Lower(at_clause.Unit().GetIdentifierName()),
	                            at_clause.GetValue().ToString());
}

bool DuckLakeMetadataManager::GetTablesWithRemovedValues(idx_t after_snapshot, idx_t last_snapshot,
                                                         set<TableIndex> &result) {
	// the changes of many snapshots are not read, the values are checked again instead
	static constexpr idx_t MAX_SNAPSHOTS = 1000;
	auto snapshot_count = last_snapshot - after_snapshot;
	if (snapshot_count > MAX_SNAPSHOTS) {
		return false;
	}
	auto changes_result = Query(StringUtil::Format(R"(
SELECT changes_made
FROM {METADATA_CATALOG}.ducklake_snapshot_changes
WHERE snapshot_id > %llu AND snapshot_id <= %llu%s;)",
	                                               after_snapshot, last_snapshot, MainSnapshotFilter()));
	changes_result->ThrowIfError("Failed to read the snapshot changes of DuckLake: ");
	idx_t read_count = 0;
	for (auto &row : *changes_result) {
		read_count++;
		auto changes = SnapshotChangeInformation::ParseChangesMade(row.IsNull(0) ? string() : row.GetValue<string>(0));
		// the same changes as the ones that make a commit forget the columns it found with values
		for (auto tables : {&changes.tables_deleted_from, &changes.tables_deleted_inlined, &changes.altered_tables,
		                    &changes.dropped_tables}) {
			result.insert(tables->begin(), tables->end());
		}
	}
	// an older DuckLake deleted the changes of the snapshots it expired
	return read_count == snapshot_count;
}

void DuckLakeMetadataManager::CheckSnapshotAfterExpiredGap(const DuckLakeSnapshot &snapshot, const Value &timestamp,
                                                           idx_t newest_snapshot_id,
                                                           const set<idx_t> &expired_in_transaction) {
	CheckSnapshotAfterExpiredGap(snapshot, timestamp, newest_snapshot_id, expired_in_transaction,
	                             transaction.GetCatalog().AttachedChain());
}

//! An expiry deletes the rows of snapshots and their commit times, and lists their ids in its own snapshot changes
void DuckLakeMetadataManager::CheckSnapshotAfterExpiredGap(const DuckLakeSnapshot &snapshot, const Value &timestamp,
                                                           idx_t newest_snapshot_id,
                                                           const set<idx_t> &expired_in_transaction,
                                                           const DuckLakeBranchChain &chain) {
	// the expiries after the snapshot, a concurrent one may have expired snapshots above the transaction's newest
	// a parent records its expiries above the cap, each branch contributes the expired ids of its own segment
	auto &catalog = transaction.GetCatalog();
	bool branch_aware = catalog.SupportsBranching();
	string branch_filter;
	if (branch_aware) {
		vector<string> branch_ids;
		for (auto &segment : chain.Segments()) {
			branch_ids.push_back(to_string(segment.branch_id));
		}
		branch_filter = " AND branch_id IN (" + StringUtil::Join(branch_ids, ", ") + ")";
	}
	auto lineage_condition = BranchLineageFilter(chain);
	auto result = Query(StringUtil::Format(R"(
SELECT changes_made%s
FROM {METADATA_CATALOG}.ducklake_snapshot_changes
WHERE snapshot_id > %llu AND changes_made LIKE '%%expired_snapshot:%%'%s;)",
	                                       branch_aware ? ", branch_id" : "", snapshot.snapshot_id, branch_filter));
	result->ThrowIfError("Failed to query the expired snapshots of DuckLake: ");
	// the transaction's own expiries are recorded by its commit, they are snapshots of the attached branch
	set<idx_t> expired_ids;
	for (auto &expired_id : expired_in_transaction) {
		if (chain.OwnerOf(expired_id) == catalog.AttachedBranchId()) {
			expired_ids.insert(expired_id);
		}
	}
	for (auto &row : *result) {
		auto changes = SnapshotChangeInformation::ParseChangesMade(row.GetValue<string>(0));
		idx_t branch_id = branch_aware ? row.GetValue<idx_t>(1) : 0;
		for (auto &expired_id : changes.expired_snapshots) {
			if (chain.OwnerOf(expired_id) == branch_id) {
				expired_ids.insert(expired_id);
			}
		}
	}
	// the newest expired snapshot the transaction could see
	auto newest_expired = expired_ids.upper_bound(newest_snapshot_id);
	if (newest_expired == expired_ids.begin() || *std::prev(newest_expired) < snapshot.snapshot_id) {
		return;
	}
	newest_expired--;
	// the remaining snapshots around it bound the gap, none may remain before it
	auto bounds = Query(StringUtil::Format(R"(
SELECT (SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot WHERE snapshot_id < %llu%s), snapshot_id,
	snapshot_time
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE snapshot_id > %llu%s
ORDER BY snapshot_id
LIMIT 1;)",
	                                       *newest_expired, lineage_condition, *newest_expired, lineage_condition));
	bounds->ThrowIfError("Failed to query the snapshots around an expired snapshot of DuckLake: ");
	for (auto &row : *bounds) {
		auto first_after_gap = row.GetValue<idx_t>(1);
		auto gap_time = row.GetValue<string>(2);
		auto first_expired = *expired_ids.begin();
		auto last_expired = *std::prev(expired_ids.lower_bound(first_after_gap));
		string older;
		if (!row.IsNull(0)) {
			auto last_before_gap = row.GetValue<idx_t>(0);
			first_expired = *expired_ids.upper_bound(last_before_gap);
			older =
			    StringUtil::Format("; it also refuses the earlier times at which snapshot %llu or an older snapshot "
			                       "was current. Use AT (VERSION => ...) to read a remaining older snapshot",
			                       last_before_gap);
		}
		string expired;
		if (first_expired == last_expired) {
			expired = StringUtil::Format("snapshot %llu was expired and its commit time is not kept", first_expired);
		} else {
			expired = StringUtil::Format("snapshots %llu to %llu were expired and their commit times are not kept",
			                             first_expired, last_expired);
		}
		// a concurrent expiry can remove snapshots up to the transaction's newest one, the survivors are newer
		string reach;
		if (first_after_gap <= newest_snapshot_id) {
			reach = StringUtil::Format("Time travel by timestamp reaches snapshot %llu (%s) and later", first_after_gap,
			                           gap_time);
		} else {
			reach = StringUtil::Format("The snapshots after the gap, from snapshot %llu (%s) on, are newer than the "
			                           "snapshot of this transaction",
			                           first_after_gap, gap_time);
		}
		throw InvalidInputException("Cannot time travel to timestamp %s: %s, so the snapshot current at that time is "
		                            "unknown. %s%s.",
		                            timestamp.ToString(), expired, reach, older);
	}
	throw InvalidInputException("Corrupt DuckLake - no snapshot remains after expired snapshot %llu", *newest_expired);
}

template <class T>
static unordered_map<idx_t, T> GetChangedSpecs(const vector<T> &old_specs, const vector<T> &new_specs) {
	unordered_map<idx_t, T> new_spec_map;
	for (auto &spec : new_specs) {
		new_spec_map[spec.table_id.index] = spec;
	}
	unordered_set<idx_t> old_spec_tables;
	for (auto &spec : old_specs) {
		old_spec_tables.insert(spec.table_id.index);
		auto entry = new_spec_map.find(spec.table_id.index);
		if (entry != new_spec_map.end() && entry->second == spec) {
			new_spec_map.erase(entry);
		}
	}
	for (auto entry = new_spec_map.begin(); entry != new_spec_map.end();) {
		if (old_spec_tables.find(entry->first) == old_spec_tables.end() && entry->second.fields.empty()) {
			entry = new_spec_map.erase(entry);
		} else {
			entry++;
		}
	}
	return new_spec_map;
}

unordered_map<idx_t, idx_t>
DuckLakeMetadataManager::GetUnchangedPartitionIds(const vector<DuckLakePartitionInfo> &existing_partitions,
                                                  const vector<DuckLakePartitionInfo> &new_partitions) {
	unordered_map<idx_t, idx_t> last_partition_index;
	unordered_set<idx_t> replaced_tables;
	for (idx_t i = 0; i < new_partitions.size(); i++) {
		last_partition_index[new_partitions[i].table_id.index] = i;
		if (new_partitions[i].replaces_equal_spec) {
			replaced_tables.insert(new_partitions[i].table_id.index);
		}
	}
	unordered_map<idx_t, idx_t> result;
	for (auto &existing : existing_partitions) {
		auto entry = last_partition_index.find(existing.table_id.index);
		if (entry == last_partition_index.end() || replaced_tables.count(existing.table_id.index)) {
			continue;
		}
		auto &last = new_partitions[entry->second];
		if (last.id.IsValid() && existing.id.IsValid() && last == existing) {
			result[last.id.GetIndex()] = existing.id.GetIndex();
		}
	}
	return result;
}

string DuckLakeMetadataManager::WriteNewPartitionKeys(const vector<DuckLakePartitionInfo> &existing_partitions,
                                                      const vector<DuckLakePartitionInfo> &new_partitions,
                                                      bool row_visibility, const DuckLakeBranchChain &chain) {
	if (new_partitions.empty()) {
		return {};
	}

	vector<string> partition_values;
	vector<string> partition_ends;
	vector<string> partition_columns;
	auto branch_id = chain.BranchId();
	auto append_partition = [&](const DuckLakePartitionInfo &partition, bool closed) {
		if (!partition.id.IsValid()) {
			// LCOV_EXCL_START
			return;
			// LCOV_EXCL_STOP
		}
		auto partition_id = partition.id.GetIndex();
		if (row_visibility) {
			// a spec closed in its own commit gets its end next to its row
			partition_values.push_back(
			    StringUtil::Format("(%d, %d, {SNAPSHOT_ID}, %d)", partition_id, partition.table_id.index, branch_id));
			if (closed) {
				partition_ends.push_back(StringUtil::Format("(%d, %d, %d, {SNAPSHOT_ID}, {SNAPSHOT_ID})", branch_id,
				                                            partition_id, branch_id));
			}
		} else {
			partition_values.push_back(StringUtil::Format("(%d, %d, {SNAPSHOT_ID}, %s)", partition_id,
			                                              partition.table_id.index, closed ? "{SNAPSHOT_ID}" : "NULL"));
		}
		for (auto &field : partition.fields) {
			partition_columns.push_back(StringUtil::Format("(%d, %d, %d, %d, %s)", partition_id,
			                                               partition.table_id.index, field.partition_key_index,
			                                               field.field_id.index, SQLString(field.transform)));
		}
	};

	unordered_map<idx_t, idx_t> last_partition_index;
	for (idx_t i = 0; i < new_partitions.size(); i++) {
		last_partition_index[new_partitions[i].table_id.index] = i;
	}
	for (idx_t i = 0; i < new_partitions.size(); i++) {
		auto &partition = new_partitions[i];
		if (i != last_partition_index[partition.table_id.index] && !partition.fields.empty()) {
			// Files written before another partition change in the same transaction can still reference this spec.
			append_partition(partition, true);
		}
	}

	auto changed_specs = GetChangedSpecs(existing_partitions, new_partitions);
	for (auto &partition : new_partitions) {
		if (partition.replaces_equal_spec) {
			// a bucket column changed type, so the last spec replaces the current one even with the same fields
			changed_specs[partition.table_id.index] = new_partitions[last_partition_index[partition.table_id.index]];
		}
	}
	set<TableIndex> altered_tables;
	for (auto &new_partition : changed_specs) {
		altered_tables.insert(new_partition.second.table_id);
		append_partition(new_partition.second, false);
	}
	string target = row_visibility ? "ducklake_partition_info (partition_id, table_id, begin_snapshot, branch_id)"
	                               : "ducklake_partition_info";
	// the ends of the replaced specs come first, the rows added below are born at the commit snapshot
	return EndRowsById(chain, "partition", "table_id", altered_tables, row_visibility) +
	       InsertValuesSql(target, partition_values) +
	       InsertValuesSql("ducklake_partition_visibility (branch_id, partition_id, row_branch_id, row_snapshot, "
	                       "end_snapshot)",
	                       partition_ends) +
	       InsertValuesSql("ducklake_partition_column", partition_columns);
}

string DuckLakeMetadataManager::WriteNewSortKeys(const vector<DuckLakeSortInfo> &existing_sorts,
                                                 const vector<DuckLakeSortInfo> &new_sorts, bool row_visibility,
                                                 const DuckLakeBranchChain &chain) {
	if (new_sorts.empty()) {
		return {};
	}

	set<TableIndex> altered_tables;
	vector<string> sort_values;
	vector<string> sort_expressions;
	for (auto &new_sort : GetChangedSpecs(existing_sorts, new_sorts)) {
		altered_tables.insert(new_sort.second.table_id);
		if (!new_sort.second.id.IsValid()) {
			// dropping sort data - skip adding new values but continue to set end_snapshot on old sort
			continue;
		}
		auto sort_id = new_sort.second.id.GetIndex();
		sort_values.push_back(StringUtil::Format("(%d, %d, {SNAPSHOT_ID}, %s)", sort_id, new_sort.second.table_id.index,
		                                         row_visibility ? to_string(chain.BranchId()) : "NULL"));
		for (auto &field : new_sort.second.fields) {
			string sort_direction = (field.sort_direction == OrderType::DESCENDING ? "DESC" : "ASC");
			string null_order = (field.null_order == OrderByNullType::NULLS_FIRST ? "NULLS_FIRST" : "NULLS_LAST");
			sort_expressions.push_back(StringUtil::Format("(%d, %d, %d, %s, %s, %s, %s)", sort_id,
			                                              new_sort.second.table_id.index, field.sort_key_index,
			                                              SQLString(field.expression), SQLString(field.dialect),
			                                              SQLString(sort_direction), SQLString(null_order)));
		}
	}
	string target =
	    row_visibility ? "ducklake_sort_info (sort_id, table_id, begin_snapshot, branch_id)" : "ducklake_sort_info";
	// the ends of the replaced sorts come first, the rows added below are born at the commit snapshot
	return EndRowsById(chain, "sort", "table_id", altered_tables, row_visibility) +
	       InsertValuesSql(target, sort_values) + InsertValuesSql("ducklake_sort_expression", sort_expressions);
}

string DuckLakeMetadataManager::WriteNewTableOptions(const vector<DuckLakeConfigOption> &new_options) {
	vector<string> values;
	for (auto &option : new_options) {
		values.push_back(StringUtil::Format("(%s, %s, 'table', %d)", SQLString(option.option.key),
		                                    SQLString(option.option.value), option.table_id.index));
	}
	return InsertValuesSql("ducklake_metadata", values);
}

//! The ends of the tag rows the new values overwrite, then the new version rows born at the commit snapshot
template <class T, class OverwrittenValues, class NewValues>
static string WriteNewColumnTagBatch(const DuckLakeBranchChain &chain, const vector<T> &new_tags, bool row_visibility,
                                     const string &kind, const string &cte_columns, const string &update_condition,
                                     const string &end_filter, const string &insert_columns,
                                     OverwrittenValues overwritten_values, NewValues new_values) {
	if (new_tags.empty()) {
		return {};
	}
	auto metadata_table = DuckLakeMetadataManager::RowTableName(kind);
	auto tags_list = StringUtil::Join(new_tags, new_tags.size(), ", ", overwritten_values);
	auto overwritten_cte =
	    StringUtil::Format("\nWITH overwritten_tags(%s) AS (\nVALUES %s\n)\n", cte_columns, tags_list);
	string batch_query;
	if (row_visibility) {
		batch_query = overwritten_cte + DuckLakeMetadataManager::EndRows(chain, kind, end_filter);
	} else {
		batch_query = overwritten_cte + StringUtil::Format(R"(UPDATE {METADATA_CATALOG}.%s
SET end_snapshot = {SNAPSHOT_ID}
FROM overwritten_tags
WHERE %s AND end_snapshot IS NULL
;)",
		                                                   metadata_table, update_condition);
	}
	vector<string> new_tag_values;
	for (auto &tag : new_tags) {
		new_tag_values.push_back(new_values(tag));
	}
	auto target = row_visibility ? metadata_table + " (" + insert_columns + ")" : metadata_table;
	return batch_query + DuckLakeMetadataManager::InsertValuesSql(target, new_tag_values);
}

string DuckLakeMetadataManager::WriteNewTags(const vector<DuckLakeTagInfo> &new_tags, bool row_visibility,
                                             const DuckLakeBranchChain &chain) {
	auto end_filter =
	    StringUtil::Format("EXISTS (SELECT 1 FROM overwritten_tags o WHERE o.tid = t.object_id AND %s = %s)",
	                       KeyColumn("o", "key"), KeyColumn("t", "key"));
	auto branch_id = chain.BranchId();
	return WriteNewColumnTagBatch(
	    chain, new_tags, row_visibility, "tag", "tid, key", "object_id=tid AND ducklake_tag.key=overwritten_tags.key",
	    end_filter, "object_id, begin_snapshot, key, value, branch_id",
	    [](const DuckLakeTagInfo &tag) { return StringUtil::Format("(%d, %s)", tag.id, SQLString(tag.key)); },
	    [row_visibility, branch_id](const DuckLakeTagInfo &tag) {
		    auto key = SQLString(tag.key);
		    auto value = DuckLakeUtil::TextLiteralOrNull(tag.value);
		    return row_visibility ? StringUtil::Format("(%d, {SNAPSHOT_ID}, %s, %s, %d)", tag.id, key, value, branch_id)
		                          : StringUtil::Format("(%d, {SNAPSHOT_ID}, NULL, %s, %s)", tag.id, key, value);
	    });
}

string DuckLakeMetadataManager::WriteNewColumnTags(const vector<DuckLakeColumnTagInfo> &new_tags, bool row_visibility,
                                                   const DuckLakeBranchChain &chain) {
	auto end_filter = StringUtil::Format(
	    "EXISTS (SELECT 1 FROM overwritten_tags o WHERE o.tid = t.table_id AND o.cid = t.column_id AND %s = %s)",
	    KeyColumn("o", "key"), KeyColumn("t", "key"));
	auto branch_id = chain.BranchId();
	return WriteNewColumnTagBatch(
	    chain, new_tags, row_visibility, "column_tag", "tid, cid, key",
	    "table_id=tid AND column_id=cid AND ducklake_column_tag.key=overwritten_tags.key", end_filter,
	    "table_id, column_id, begin_snapshot, key, value, branch_id",
	    [](const DuckLakeColumnTagInfo &tag) {
		    return StringUtil::Format("(%d, %d, %s)", tag.table_id.index, tag.field_index.index, SQLString(tag.key));
	    },
	    [row_visibility, branch_id](const DuckLakeColumnTagInfo &tag) {
		    auto key = SQLString(tag.key);
		    auto value = DuckLakeUtil::TextLiteralOrNull(tag.value);
		    return row_visibility ? StringUtil::Format("(%d, %d, {SNAPSHOT_ID}, %s, %s, %d)", tag.table_id.index,
		                                               tag.field_index.index, key, value, branch_id)
		                          : StringUtil::Format("(%d, %d, {SNAPSHOT_ID}, NULL, %s, %s)", tag.table_id.index,
		                                               tag.field_index.index, key, value);
	    });
}

string DuckLakeMetadataManager::WriteNewViewColumnTags(const vector<DuckLakeViewColumnTagInfo> &new_tags,
                                                       bool row_visibility, const DuckLakeBranchChain &chain) {
	auto end_filter =
	    StringUtil::Format("EXISTS (SELECT 1 FROM overwritten_tags o WHERE o.vid = t.view_id AND %s = %s AND %s = %s)",
	                       DuckLakeUtil::WithBinaryCollation("o.col"), KeyColumn("t", "column_name"),
	                       DuckLakeUtil::WithBinaryCollation("o.k"), KeyColumn("t", "key"));
	auto branch_id = chain.BranchId();
	return WriteNewColumnTagBatch(
	    chain, new_tags, row_visibility, "view_column_tag", "vid, col, k",
	    "view_id=vid AND ducklake_view_column_tag.column_name=overwritten_tags.col AND "
	    "ducklake_view_column_tag.key=overwritten_tags.k",
	    end_filter, "view_id, column_name, begin_snapshot, key, value, branch_id",
	    [](const DuckLakeViewColumnTagInfo &tag) {
		    return StringUtil::Format("(%d, %s, %s)", tag.view_id.index, SQLString(tag.column_name.GetIdentifierName()),
		                              SQLString(tag.key));
	    },
	    [row_visibility, branch_id](const DuckLakeViewColumnTagInfo &tag) {
		    auto column_name = SQLString(tag.column_name.GetIdentifierName());
		    auto key = SQLString(tag.key);
		    auto value = DuckLakeUtil::TextLiteralOrNull(tag.value);
		    return row_visibility ? StringUtil::Format("(%d, %s, {SNAPSHOT_ID}, %s, %s, %d)", tag.view_id.index,
		                                               column_name, key, value, branch_id)
		                          : StringUtil::Format("(%d, %s, {SNAPSHOT_ID}, NULL, %s, %s)", tag.view_id.index,
		                                               column_name, key, value);
	    });
}

struct ColumnStatsSQL {
	string contains_null;
	string contains_nan;
	string min_val;
	string max_val;
	string extra_stats;
	string min_is_exact;
	string max_is_exact;

	static ColumnStatsSQL FromColumnStats(const DuckLakeGlobalColumnStatsInfo &col_stats) {
		ColumnStatsSQL result;
		result.contains_null =
		    col_stats.has_contains_null ? DuckLakeUtil::BoolLiteral(col_stats.contains_null) : "NULL";
		result.contains_nan = col_stats.has_contains_nan ? DuckLakeUtil::BoolLiteral(col_stats.contains_nan) : "NULL";
		result.min_val = col_stats.has_min ? DuckLakeUtil::StatsToString(col_stats.min_val) : "NULL";
		result.max_val = col_stats.has_max ? DuckLakeUtil::StatsToString(col_stats.max_val) : "NULL";
		result.extra_stats = col_stats.has_extra_stats ? col_stats.extra_stats : "NULL";
		result.min_is_exact = col_stats.has_min ? DuckLakeUtil::BoolLiteral(col_stats.min_is_exact) : "NULL";
		result.max_is_exact = col_stats.has_max ? DuckLakeUtil::BoolLiteral(col_stats.max_is_exact) : "NULL";
		return result;
	}
};

string DuckLakeMetadataManager::InsertTableColumnStatsSql(const DuckLakeGlobalStatsInfo &stats,
                                                          bool write_stats_exactness) {
	vector<string> column_stats_values;
	for (auto &col_stats : stats.column_stats) {
		auto sql = ColumnStatsSQL::FromColumnStats(col_stats);
		auto column_stats_value =
		    StringUtil::Format("(%d, %d, %s, %s, %s, %s, %s", stats.table_id.index, col_stats.column_id.index,
		                       sql.contains_null, sql.contains_nan, sql.min_val, sql.max_val, sql.extra_stats);
		if (write_stats_exactness) {
			column_stats_value += StringUtil::Format(", %s, %s", sql.min_is_exact, sql.max_is_exact);
		}
		column_stats_values.push_back(column_stats_value + ")");
	}
	return InsertValuesSql("ducklake_table_column_stats", column_stats_values);
}

static string RowCounterConflictText(TableIndex table_id) {
	return CounterConflictText(ROW_ID_COUNTER_NAME + to_string(table_id.index));
}

string DuckLakeMetadataManager::GuardedRowCounterSql(TableIndex table_id, idx_t base, idx_t next_row_id) {
	return GuardedCounterSql(StringUtil::Format("next_row_id = %d", base), next_row_id,
	                         RowCounterConflictText(table_id));
}

string DuckLakeMetadataManager::GuardedFirstRowCounterSql(TableIndex table_id, idx_t next_row_id) {
	auto no_stats_row = StringUtil::Format(
	    "NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_table_stats WHERE table_id = %d)", table_id.index);
	return GuardedCounterSql(no_stats_row, next_row_id, RowCounterConflictText(table_id));
}

//! The one shape of a new stats row, with the count and the size of main and the row counter every lineage shares
static string InsertTableStatsRowSql(TableIndex table_id, const string &record_count, const string &next_row_id,
                                     idx_t table_size_bytes) {
	return StringUtil::Format("INSERT INTO {METADATA_CATALOG}.ducklake_table_stats VALUES (%d, %s, %s, %d);",
	                          table_id.index, record_count, next_row_id, table_size_bytes);
}

string DuckLakeMetadataManager::MoveRowCounterSql(const DuckLakeGlobalStatsInfo &stats) {
	if (!stats.row_id_base.IsValid()) {
		// a commit that numbered no row of the table leaves its row counter as it is
		return string();
	}
	if (!stats.stats_row_exists) {
		// a table without a stats row holds no data on main and the guard keeps that true, so the zero count is exact
		return InsertTableStatsRowSql(stats.table_id, "0", GuardedFirstRowCounterSql(stats.table_id, stats.next_row_id),
		                              0);
	}
	return StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_table_stats SET next_row_id=%s WHERE table_id=%d;",
	                          GuardedRowCounterSql(stats.table_id, stats.row_id_base.GetIndex(), stats.next_row_id),
	                          stats.table_id.index);
}

string DuckLakeMetadataManager::UpdateGlobalTableStatsSql(const DuckLakeGlobalStatsInfo &stats,
                                                          bool write_stats_exactness, bool guard_row_counter) {
	string batch_query;
	auto record_count = stats.record_count_unknown ? string("NULL") : to_string(stats.record_count);

	// without the guard the stats entry of the commit says whether the table has a stats row
	bool insert_stats_row = guard_row_counter ? !stats.stats_row_exists : !stats.initialized;
	if (insert_stats_row) {
		auto next_row_id = guard_row_counter ? GuardedFirstRowCounterSql(stats.table_id, stats.next_row_id)
		                                     : to_string(stats.next_row_id);
		batch_query += InsertTableStatsRowSql(stats.table_id, record_count, next_row_id, stats.table_size_bytes);
	} else {
		// with the guard a statement that numbered no row leaves the row counter to the commits that number rows
		string next_row_id;
		if (!guard_row_counter) {
			next_row_id = StringUtil::Format(", next_row_id=%d", stats.next_row_id);
		} else if (stats.row_id_base.IsValid()) {
			next_row_id = ", next_row_id=" +
			              GuardedRowCounterSql(stats.table_id, stats.row_id_base.GetIndex(), stats.next_row_id);
		}
		batch_query += StringUtil::Format("UPDATE {METADATA_CATALOG}.ducklake_table_stats SET record_count=%s, "
		                                  "file_size_bytes=%d%s WHERE table_id=%d;",
		                                  record_count, stats.table_size_bytes, next_row_id, stats.table_id.index);
	}
	if (!stats.initialized) {
		batch_query += InsertTableColumnStatsSql(stats, write_stats_exactness);
	} else {
		// One UPDATE for all columns, which only changes existing rows: a column without a stats row, such as a struct
		// container, stays without one. ANSI CAST(... AS BOOLEAN) works on DuckDB, Postgres and SQLite, where `::` does
		// not parse.
		if (!stats.column_stats.empty()) {
			vector<string> new_values;
			for (auto &col_stats : stats.column_stats) {
				auto sql = ColumnStatsSQL::FromColumnStats(col_stats);
				auto value = StringUtil::Format("(%d, CAST(%s AS BOOLEAN), CAST(%s AS BOOLEAN), %s, %s, %s",
				                                col_stats.column_id.index, sql.contains_null, sql.contains_nan,
				                                sql.min_val, sql.max_val, sql.extra_stats);
				if (write_stats_exactness) {
					value += StringUtil::Format(", CAST(%s AS BOOLEAN), CAST(%s AS BOOLEAN)", sql.min_is_exact,
					                            sql.max_is_exact);
				}
				new_values.push_back(value + ")");
			}
			string exactness_columns;
			string exactness_set;
			if (write_stats_exactness) {
				exactness_columns = ", new_min_is_exact, new_max_is_exact";
				exactness_set = ", min_is_exact=new_min_is_exact, max_is_exact=new_max_is_exact";
			}
			batch_query += StringUtil::Format(
			    "WITH new_values(cid, new_contains_null, new_contains_nan, new_min, new_max, new_extra_stats%s) AS "
			    "(VALUES %s) UPDATE {METADATA_CATALOG}.ducklake_table_column_stats SET "
			    "contains_null=new_contains_null, "
			    "contains_nan=new_contains_nan, min_value=new_min, max_value=new_max, extra_stats=new_extra_stats%s "
			    "FROM new_values WHERE table_id=%d AND column_id=cid;",
			    exactness_columns, StringUtil::Join(new_values, ", "), exactness_set, stats.table_id.index);
		}
	}
	return batch_query;
}

string DuckLakeMetadataManager::AddInlinedRowCountsSql(TableIndex table_id,
                                                       const vector<Identifier> &inlined_table_names) {
	string batch_query;
	// deleted inlined rows stay stored until a flush writes them to a file, one statement per table bounds the depth
	for (auto &inlined_table_name : inlined_table_names) {
		batch_query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_table_stats
SET record_count = record_count + (SELECT COUNT(*) FROM {METADATA_CATALOG}.%s)
WHERE table_id = %d AND record_count IS NOT NULL;)",
		                                  inlined_table_name, table_id.index);
	}
	return batch_query;
}

string DuckLakeMetadataManager::RefreshTableSizesSql(const set<TableIndex> &table_ids,
                                                     const set<TableIndex> &record_count_tables, bool file_events) {
	string batch_query;
	for (auto &table_id : table_ids) {
		auto data_files = DataFileSource(file_events, "{METADATA_CATALOG}", table_id.index);
		string record_count;
		if (record_count_tables.find(table_id) != record_count_tables.end()) {
			// an unknown count stays unknown
			record_count = StringUtil::Format(R"(, record_count = CASE WHEN record_count IS NULL THEN NULL ELSE (
	SELECT COALESCE(SUM(data.record_count), 0)
	FROM %s data
	WHERE data.table_id = %d AND data.end_snapshot IS NULL
) END)",
			                                  data_files, table_id.index);
		}
		batch_query += StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_table_stats SET file_size_bytes = (
	SELECT COALESCE(SUM(data.file_size_bytes), 0)
	FROM %s data
	WHERE data.table_id = %d AND data.end_snapshot IS NULL
)%s WHERE table_id = %d;)",
		                                  data_files, table_id.index, record_count, table_id.index);
	}
	return batch_query;
}

string DuckLakeMetadataManager::SnapshotFilterSql(const DuckLakeSnapshotFilter &filter) const {
	auto &catalog = transaction.GetCatalog();
	vector<string> conditions;
	if (filter.exclude_latest) {
		string head_filter;
		if (catalog.SupportsBranching()) {
			head_filter = StringUtil::Format(" WHERE branch_id = %llu", catalog.AttachedBranchId());
		}
		conditions.push_back(StringUtil::Format(
		    "snapshot_id != (SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot%s)", head_filter));
	}
	if (!filter.older_than.empty()) {
		conditions.push_back(
		    StringUtil::Format("snapshot_time::TIMESTAMPTZ < %s", SQLString::ToString(filter.older_than)));
	}
	if (filter.has_snapshot_ids) {
		auto ids = GenerateIDList(filter.snapshot_ids);
		conditions.push_back(ids.empty() ? "FALSE" : StringUtil::Format("snapshot_id IN (%s)", ids));
	}
	if (filter.branch_id.IsValid()) {
		conditions.push_back(StringUtil::Format("branch_id = %llu", filter.branch_id.GetIndex()));
	}
	if (filter.chain_only && catalog.SupportsBranching()) {
		conditions.push_back("(" + catalog.AttachedChain().Predicate("") + ")");
	}
	return StringUtil::Join(conditions, " AND ");
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadSnapshots(const string &filter) {
	// the snapshot ids of a chain view are unique, so they order its rows
	bool branch_aware = transaction.GetCatalog().SupportsBranching();
	auto res = Query(StringUtil::Format(R"(
SELECT snapshot_id, snapshot_time, schema_version, changes_made, author, commit_message, commit_extra_info, next_file_id
FROM {METADATA_CATALOG}.ducklake_snapshot
LEFT JOIN {METADATA_CATALOG}.ducklake_snapshot_changes USING (snapshot_id%s)
%s %s
ORDER BY snapshot_id ASC
)",
	                                    branch_aware ? ", branch_id" : "", filter.empty() ? "" : "WHERE", filter));
	res->ThrowIfError("Failed to get snapshot information from DuckLake: ");
	return res;
}

vector<DuckLakeSnapshotInfo> DuckLakeMetadataManager::GetAllSnapshots(const DuckLakeSnapshotFilter &filter) {
	auto res = ReadSnapshots(SnapshotFilterSql(filter));
	auto &context = *transaction.GetConnection().context;
	vector<DuckLakeSnapshotInfo> snapshots;

	for (auto &row : *res) {
		DuckLakeSnapshotInfo snapshot_info;
		snapshot_info.id = row.GetValue<idx_t>(0);
		snapshot_info.time = row.GetBaseValue(1).CastAs(context, LogicalType::TIMESTAMP_TZ).GetValue<timestamp_tz_t>();
		snapshot_info.schema_version = row.GetValue<idx_t>(2);
		snapshot_info.change_info.changes_made = row.IsNull(3) ? string() : row.GetValue<string>(3);
		snapshot_info.author = row.GetBaseValue(4);
		snapshot_info.commit_message = row.GetBaseValue(5);
		snapshot_info.commit_extra_info = row.GetBaseValue(6);
		snapshot_info.next_file_id = row.GetValue<idx_t>(7);
		snapshots.push_back(std::move(snapshot_info));
	}
	return snapshots;
}

timestamp_tz_t DuckLakeMetadataManager::GetSnapshotTime(idx_t branch_id, idx_t snapshot_id) {
	DuckLakeSnapshotFilter filter;
	filter.has_snapshot_ids = true;
	filter.snapshot_ids.push_back(snapshot_id);
	filter.branch_id = branch_id;
	auto snapshots = GetAllSnapshots(filter);
	return snapshots.empty() ? timestamp_tz_t(0) : snapshots[0].time;
}

vector<DuckLakeFileForCleanup> DuckLakeMetadataManager::GetOldFilesForCleanup(ClientContext &context,
                                                                              const string &older_than) {
	string query = R"(
SELECT data_file_id, path, path_is_relative, schedule_start
FROM {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion
)";
	if (!older_than.empty()) {
		query += StringUtil::Format("WHERE schedule_start::TIMESTAMPTZ < %s", SQLString::ToString(older_than));
	}
	auto res = Query(query);
	res->ThrowIfError("Failed to get files scheduled for deletion from DuckLake: ");
	vector<DuckLakeFileForCleanup> result;
	for (auto &row : *res) {
		DuckLakeFileForCleanup info;
		info.id = DataFileIndex(row.GetValue<idx_t>(0));
		info.path = FromRelativePath(ReadPath(row, 1));
		info.time = row.GetBaseValue(3).CastAs(context, LogicalType::TIMESTAMP_TZ).GetValue<timestamp_tz_t>();
		result.push_back(std::move(info));
	}
	if (result.empty()) {
		return result;
	}
	// a file that was added more than once stays while another row names it
	unordered_map<string, string> directories;
	auto known_files = GetKnownFiles(CleanupType::OLD_FILES, older_than, directories);
	vector<DuckLakeFileForCleanup> unused_files;
	for (auto &file : result) {
		if (!known_files.count(CanonicalFilePath(file.path, directories))) {
			unused_files.push_back(std::move(file));
		}
	}
	return unused_files;
}

string DuckLakeMetadataManager::GetKnownFilesForCleanupQuery(CleanupType type, const string &older_than) const {
	string query = R"(SELECT REPLACE(
           CASE
               WHEN NOT file_relative THEN file_path
               ELSE CASE
                        WHEN NOT table_relative THEN table_path || file_path
                        ELSE CASE
                                 WHEN NOT schema_relative THEN schema_path || table_path || file_path
                                 ELSE {DATA_PATH} || schema_path || table_path || file_path
                             END
                   END
           END,
           '\',
           '/'
       ) AS full_path
FROM
  (SELECT COALESCE(s.path, '') AS schema_path, COALESCE(t.path, '') AS table_path, file_path,
          (s.path IS NULL OR s.path_is_relative) AS schema_relative,
          (t.path IS NULL OR t.path_is_relative) AS table_relative, file_relative FROM (
    SELECT f.path AS file_path, f.path_is_relative AS file_relative, table_id
    FROM {METADATA_CATALOG}.ducklake_data_file f
    UNION ALL
    SELECT f.path AS file_path, f.path_is_relative AS file_relative, table_id
    FROM {METADATA_CATALOG}.ducklake_delete_file f
  ) AS f
   JOIN {METADATA_CATALOG}.ducklake_table t ON f.table_id = t.table_id
   JOIN {METADATA_CATALOG}.ducklake_schema s ON t.schema_id = s.schema_id) AS r
)";
	if (type == CleanupType::OLD_FILES && older_than.empty()) {
		return query;
	}
	query += R"(
UNION ALL
SELECT REPLACE(
    CASE
        WHEN NOT f.path_is_relative THEN f.path
        ELSE {DATA_PATH} || f.path
    END ,
           '\',
           '/'
) AS full_path
FROM {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion f
)";
	if (type == CleanupType::OLD_FILES) {
		query += StringUtil::Format("WHERE f.schedule_start::TIMESTAMPTZ >= %s", SQLString::ToString(older_than));
	}
	return query;
}

unique_ptr<QueryResult> DuckLakeMetadataManager::QueryAtHead(string query) {
	if (CommitsEachStatement()) {
		// such a catalog reads its head with every statement
		return Query(query);
	}
	SubstituteCatalogPlaceholders(query);
	return transaction.ExecuteRawAtHead(std::move(query));
}

unique_ptr<QueryResult> DuckLakeMetadataManager::TryQueryAtHead(string query) {
	return QueryAtHead(std::move(query));
}

void DuckLakeMetadataManager::VerifyNoCommitBesideMigration() {
	if (rebuilds_snapshots) {
		return;
	}
	// a commit raises the newest snapshot of its own branch alone
	auto query = StringUtil::Format("SELECT %s, MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot GROUP BY 1",
	                                transaction.GetCatalog().SupportsBranching() ? "branch_id" : "0");
	auto last_snapshots = [](QueryResult &result) {
		result.ThrowIfError("Failed to get the last snapshots from DuckLake: ");
		map<idx_t, idx_t> snapshots;
		for (auto &row : result) {
			snapshots.emplace(row.GetValue<idx_t>(0), row.GetValue<idx_t>(1));
		}
		return snapshots;
	};
	auto head = QueryAtHead(query);
	if (head->HasError() && IsRetryableCommitError(head->GetError())) {
		// a SQLite writer locked its own second connection out, no other transaction commits beside such a lock
		return;
	}
	if (last_snapshots(*head) != last_snapshots(*Query(query))) {
		throw InvalidInputException("ducklake_cleanup_old_files cannot run in the transaction that migrated the "
		                            "DuckLake, since another transaction committed beside it. Commit the migration "
		                            "first");
	}
}

vector<string> DuckLakeMetadataManager::GetKnownFilePaths(CleanupType type, const string &older_than) {
	auto query = GetKnownFilesForCleanupQuery(type, older_than);
	vector<string> result;
	auto read_paths = [&](unique_ptr<QueryResult> known_files_res) {
		known_files_res->ThrowIfError("Failed to get files scheduled for deletion from DuckLake: ");
		for (auto &row : *known_files_res) {
			result.push_back(row.GetValue<string>(0));
		}
	};
	// the view of the transaction names what it wrote itself
	bool read_view = transaction.WroteMetadata();
	auto &metadata_catalog = transaction.GetMetadataCatalog();
	if (metadata_catalog.InMemory() && !metadata_catalog.IsDuckCatalog()) {
		// the only transaction a SQLite catalog in memory takes sees its head
		read_view = true;
	} else if (type == CleanupType::OLD_FILES && transaction.ExpiredSnapshotsInMetadataTransaction()) {
		// the head still names the files that this transaction expired, which its dry run lists
		read_view = true;
	} else if (type == CleanupType::OLD_FILES && transaction.MigratedCatalog()) {
		// a second connection cannot read the tables that the migration changed
		VerifyNoCommitBesideMigration();
		read_view = true;
	} else if (!transaction.CreatedCatalog()) {
		// the head names what other transactions committed
		auto head_files_res = QueryAtHead(query);
		// a SQLite writer can lock its own second connection out, no other transaction commits beside such a lock
		bool locked_out = read_view && head_files_res->HasError() && IsRetryableCommitError(head_files_res->GetError());
		if (!locked_out) {
			read_paths(std::move(head_files_res));
		}
	}
	if (read_view) {
		read_paths(Query(query));
	}
	return result;
}

vector<string> DuckLakeMetadataManager::GetMetadataTableNames() {
	auto &catalog = transaction.GetCatalog();
	auto &schema_name = catalog.MetadataSchemaName();
	auto &context = *transaction.GetConnection().context;
	auto &metadata_catalog = Catalog::GetCatalog(context, Identifier(catalog.MetadataDatabaseName()));
	auto &schema = metadata_catalog.GetSchema(context, schema_name);
	vector<string> names;
	schema.Scan(context, CatalogType::TABLE_ENTRY,
	            [&](CatalogEntry &entry) { names.push_back(entry.name.GetIdentifierName()); });
	std::sort(names.begin(), names.end());
	return names;
}

unique_ptr<QueryResult> DuckLakeMetadataManager::ReadMetadataTable(const string &table_name) {
	auto names = GetMetadataTableNames();
	if (std::find(names.begin(), names.end(), table_name) == names.end()) {
		throw CatalogException("\"%s\" is not a table of the DuckLake metadata catalog", table_name);
	}
	auto result = Query("SELECT * FROM {METADATA_CATALOG}." + SQLIdentifier::ToString(table_name));
	result->ThrowIfError("Failed to read a table of the DuckLake metadata catalog: ");
	return result;
}

string DuckLakeMetadataManager::CanonicalFilePath(const string &path,
                                                  optional_ptr<unordered_map<string, string>> directories,
                                                  bool exact_name) {
	auto normalized = exact_name ? path : StringUtil::Replace(path, "\\", "/");
	auto parsed = Path::FromString(normalized);
	auto separator = normalized.rfind('/');
	if (parsed.IsLocal() && directories && separator != string::npos) {
		auto directory = normalized.substr(0, separator + 1);
		auto entry = directories->find(directory);
		if (entry == directories->end()) {
			entry = directories->emplace(directory, GetFileSystem().CanonicalizePath(directory)).first;
		}
		auto canonical_path = entry->second + normalized.substr(separator);
		// a case insensitive file system can spell one file name in two ways
		return exact_name ? canonical_path : StringUtil::Lower(canonical_path);
	}
	if (parsed.IsLocal()) {
		return GetFileSystem().CanonicalizePath(normalized);
	}
	// key remote paths by authority and path so scheme aliases and query strings match
	auto path_start = parsed.GetScheme().size();
	auto query_start = exact_name ? string::npos : normalized.find('?', path_start);
	auto path_end = query_start == string::npos ? normalized.size() : query_start;
	return normalized.substr(path_start, path_end - path_start);
}

unordered_set<string> DuckLakeMetadataManager::GetKnownFiles(CleanupType type, const string &older_than,
                                                             optional_ptr<unordered_map<string, string>> directories) {
	vector<string> written_files;
	transaction.manager.Cast<DuckLakeTransactionManager>().GetWrittenFiles(written_files);
	// collected first, a writer that commits meanwhile is found at the head of the catalog
	unordered_set<string> known_files;
	for (auto &path : GetKnownFilePaths(type, older_than)) {
		known_files.insert(CanonicalFilePath(path, directories));
	}
	for (auto &path : written_files) {
		known_files.insert(CanonicalFilePath(path, directories));
	}
	return known_files;
}

vector<DuckLakeFileForCleanup> DuckLakeMetadataManager::GetOrphanFilesForCleanup(const string &older_than) {
	string filter;
	if (!older_than.empty()) {
		filter = StringUtil::Format(" AND last_modified::TIMESTAMPTZ < %s", SQLString::ToString(older_than));
	}

	// files of the open transactions of every DuckLake, collected before the listing and again behind it
	auto &transaction_manager = transaction.manager.Cast<DuckLakeTransactionManager>();
	vector<string> written_files;
	transaction_manager.GetWrittenFiles(written_files);

	auto query = StringUtil::Format(R"(SELECT filename
FROM read_blob({DATA_PATH} || '**') files
WHERE (suffix(filename, '.parquet') OR suffix(filename, '.puffin'))
%s)",
	                                filter);
	SubstituteCatalogPlaceholders(query);
	auto res = transaction.ExecuteRaw(query);
	res->ThrowIfError("Failed to get files scheduled for deletion from DuckLake: ");
	auto known_files = GetKnownFiles(CleanupType::ORPHANED_FILES, older_than);
	for (auto &path : written_files) {
		known_files.insert(CanonicalFilePath(path));
	}

	vector<DuckLakeFileForCleanup> result;
	for (auto &row : *res) {
		auto path = row.GetValue<string>(0);
		if (known_files.count(CanonicalFilePath(path))) {
			continue;
		}
		DuckLakeFileForCleanup info;
		info.path = std::move(path);
		result.push_back(std::move(info));
	}
	return result;
}

vector<DuckLakeFileForCleanup> DuckLakeMetadataManager::GetFilesForCleanup(ClientContext &context,
                                                                           const string &older_than, CleanupType type) {
	switch (type) {
	case CleanupType::OLD_FILES:
		return GetOldFilesForCleanup(context, older_than);
	case CleanupType::ORPHANED_FILES:
		return GetOrphanFilesForCleanup(older_than);
	default:
		throw InternalException("CleanupType in DuckLakeMetadataManager::GetFilesForCleanup is not valid");
	}
}

void DuckLakeMetadataManager::RemoveFilesScheduledForCleanup(const vector<DuckLakeFileForCleanup> &cleaned_up_files) {
	auto deleted_file_ids = GenerateIDList(cleaned_up_files);
	auto result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_files_scheduled_for_deletion
WHERE data_file_id IN (%s);
)",
	                                         deleted_file_ids));
	result->ThrowIfError("Failed to delete scheduled cleanup files in DuckLake: ");
}

idx_t DuckLakeMetadataManager::GetNextColumnId(TableIndex table_id) {
	if (transaction.GetCatalog().SupportsBranching()) {
		// every lineage of a 2.0 catalog numbers the columns of a table from its row of the column id counter
		auto result = Query(ReadColumnCountersSql({table_id}));
		auto counters = ParseColumnCounters(*result);
		auto counter = counters.find(table_id);
		if (counter == counters.end()) {
			throw TransactionException(MissingColumnCounterRowText(table_id));
		}
		return counter->second;
	}
	// before 1.1, a column added and dropped in one transaction left no column row, only its id in the data files
	auto result = Query(StringUtil::Format(R"(
	SELECT MAX(column_id)
	FROM (
		SELECT MAX(column_id) AS column_id FROM {METADATA_CATALOG}.ducklake_column WHERE table_id=%d
		UNION ALL
		SELECT MAX(column_id) AS column_id FROM {METADATA_CATALOG}.ducklake_file_column_stats WHERE table_id=%d
	) AS column_ids
)",
	                                       table_id.index, table_id.index));
	result->ThrowIfError("Failed to get next column id in DuckLake: ");
	for (auto &row : *result) {
		if (row.IsNull(0)) {
			// LCOV_EXCL_START
			break;
			// LCOV_EXCL_STOP
		}
		return row.GetValue<idx_t>(00) + 1;
	}
	throw InternalException("Invalid result for GetNextColumnId");
}

unordered_map<idx_t, idx_t> DuckLakeMetadataManager::GetNextColumnIds() {
	unordered_map<idx_t, idx_t> next_column_ids;
	if (transaction.GetCatalog().SupportsBranching()) {
		auto result = Query("SELECT table_id, next_column_id FROM {METADATA_CATALOG}.ducklake_column_id_counter;");
		for (auto &counter : ParseColumnCounters(*result)) {
			next_column_ids.emplace(counter.first.index, counter.second);
		}
		return next_column_ids;
	}
	// the ids of the data files count as well, as in GetNextColumnId
	auto result = Query(NextColumnIdsSql(string(), string()));
	result->ThrowIfError("Failed to get the next column ids in DuckLake: ");
	for (auto &row : *result) {
		next_column_ids[row.GetValue<idx_t>(0)] = row.GetValue<idx_t>(1);
	}
	return next_column_ids;
}

string DuckLakeMetadataManager::WriteMergeAdjacent(const vector<DuckLakeCompactedFileInfo> &compactions,
                                                   const vector<DuckLakePath> &resolved_paths, bool file_events) {
	if (compactions.empty()) {
		return {};
	}
	if (resolved_paths.size() != compactions.size()) {
		throw InternalException("WriteMergeAdjacent: resolved_paths size mismatch");
	}
	vector<DataFileIndex> source_ids;
	vector<string> scheduled_deletions;
	for (idx_t i = 0; i < compactions.size(); ++i) {
		auto &compaction = compactions[i];
		D_ASSERT(!compaction.path.empty());
		source_ids.push_back(compaction.source_id);
		scheduled_deletions.push_back(ScheduledDeletionTuple(compaction.source_id.index, resolved_paths[i]));
	}
	auto deleted_file_ids = GenerateIDList(source_ids);
	// for each file that has been compacted - delete it from the list of data files entirely
	// including all other info (stats, delete files, partition values, etc)
	vector<string> tables_to_delete_from {"ducklake_data_file", "ducklake_file_column_stats", "ducklake_delete_file",
	                                      "ducklake_file_partition_value", "ducklake_file_variant_stats"};
	// add the files we clear to the deletion schedule while their rows still have the size
	auto batch_query = ScheduleFilesSql(scheduled_deletions, file_events, "ducklake_data_file", "data_file_id");
	if (file_events) {
		tables_to_delete_from.push_back("ducklake_file_visibility");
		// the delete file rows go away below, their events first
		batch_query += StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_delete_file_visibility
WHERE delete_file_id IN (SELECT delete_file_id FROM {METADATA_CATALOG}.ducklake_delete_file WHERE data_file_id IN (%s));
)",
		                                  deleted_file_ids);
	}
	for (auto &delete_from_tbl : tables_to_delete_from) {
		batch_query += StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE data_file_id IN (%s);
)",
		                                  delete_from_tbl, deleted_file_ids);
	}
	return batch_query;
}
//! Moves the add or delete event of the files to the snapshot, a file without a delete event gets one
static string CompactionEventUpdates(const string &visibility_table, const string &id_column, bool is_delete,
                                     idx_t snapshot_id, const vector<DataFileIndex> &file_ids,
                                     const DuckLakeBranchChain &chain) {
	auto id_list = GenerateIDList(file_ids);
	auto result = StringUtil::Format("UPDATE {METADATA_CATALOG}.%s SET snapshot_id = %llu WHERE branch_id = %llu AND "
	                                 "is_delete = %s AND %s IN (%s);\n",
	                                 visibility_table, snapshot_id, chain.BranchId(), is_delete ? "TRUE" : "FALSE",
	                                 id_column, id_list);
	if (is_delete) {
		result += DuckLakeMetadataManager::FileEndEvents(chain, visibility_table, id_column, id_column, id_list,
		                                                 to_string(snapshot_id));
	}
	return result;
}

string DuckLakeMetadataManager::WriteDeleteRewrites(const vector<DuckLakeCompactedFileInfo> &compactions,
                                                    bool file_events, const DuckLakeBranchChain &chain) {
	if (compactions.empty()) {
		return {};
	}
	unordered_map<idx_t, idx_t> table_idx_last_snapshot;
	for (idx_t i = compactions.size(); i > 0; i--) {
		auto &compaction = compactions[i - 1];
		if (table_idx_last_snapshot.find(compaction.table_index.index) == table_idx_last_snapshot.end()) {
			table_idx_last_snapshot[compaction.table_index.index] = compaction.rewrite_snapshot.GetIndex();
		}
	}

	if (file_events) {
		map<idx_t, vector<DataFileIndex>> ended_delete_files;
		map<idx_t, vector<DataFileIndex>> ended_data_files;
		map<idx_t, vector<DataFileIndex>> new_data_files;
		for (auto &compaction : compactions) {
			D_ASSERT(!compaction.path.empty());
			auto last_snapshot = table_idx_last_snapshot[compaction.table_index.index];
			if (compaction.delete_file_id.IsValid() && !compaction.delete_file_end_snapshot.IsValid()) {
				ended_delete_files[last_snapshot].push_back(compaction.delete_file_id);
			}
			ended_data_files[last_snapshot].push_back(compaction.source_id);
			if (compaction.new_id.IsValid()) {
				new_data_files[last_snapshot].push_back(compaction.new_id);
			}
		}
		string batch_query;
		for (auto &entry : ended_delete_files) {
			batch_query += CompactionEventUpdates("ducklake_delete_file_visibility", "delete_file_id", true,
			                                      entry.first, entry.second, chain);
		}
		for (auto &entry : ended_data_files) {
			batch_query += CompactionEventUpdates("ducklake_file_visibility", "data_file_id", true, entry.first,
			                                      entry.second, chain);
		}
		for (auto &entry : new_data_files) {
			batch_query += CompactionEventUpdates("ducklake_file_visibility", "data_file_id", false, entry.first,
			                                      entry.second, chain);
		}
		return batch_query;
	}
	string batch_query;
	for (idx_t i = 0; i < compactions.size(); ++i) {
		auto &compaction = compactions[i];
		D_ASSERT(!compaction.path.empty());
		if (compaction.delete_file_id.IsValid() && !compaction.delete_file_end_snapshot.IsValid()) {
			batch_query += StringUtil::Format(R"(
				UPDATE {METADATA_CATALOG}.ducklake_delete_file SET end_snapshot = %llu
				WHERE delete_file_id = %llu;
				)",
			                                  table_idx_last_snapshot[compaction.table_index.index],
			                                  compaction.delete_file_id.index);
		}
		// We must update the data file table
		batch_query +=
		    StringUtil::Format(R"(
		UPDATE {METADATA_CATALOG}.ducklake_data_file SET end_snapshot = %llu
		WHERE data_file_id = %llu;
		)",
		                       table_idx_last_snapshot[compaction.table_index.index], compaction.source_id.index);
		// update the snapshot of our newly added file (if it was created)
		if (compaction.new_id.IsValid()) {
			batch_query +=
			    StringUtil::Format(R"(
				UPDATE {METADATA_CATALOG}.ducklake_data_file SET begin_snapshot = %llu
				WHERE data_file_id = %llu;
				)",
			                       table_idx_last_snapshot[compaction.table_index.index], compaction.new_id.index);
		}
	}
	return batch_query;
}

string DuckLakeMetadataManager::WriteCompactions(const vector<DuckLakeCompactedFileInfo> &compactions,
                                                 CompactionType type, const vector<DuckLakePath> &resolved_paths,
                                                 bool file_events, const DuckLakeBranchChain &chain) {
	switch (type) {
	case CompactionType::MERGE_ADJACENT_TABLES:
		return WriteMergeAdjacent(compactions, resolved_paths, file_events);
	case CompactionType::REWRITE_DELETES:
		return WriteDeleteRewrites(compactions, file_events, chain);
	default:
		throw InternalException("DuckLakeMetadataManager::WriteCompactions: CompactionType is not accepted");
	}
}

//! Selects the files that a filter matches or whose range no remaining snapshot lies in, minus the retained ones
static string UnusedFilesQuery(const string &file_source, const string &file_id_column, const string &filter,
                               const string &retained_filter, const string &visibility_guard,
                               const string &snapshot_filter, const string &removed_filter = string()) {
	// only the first remaining snapshot of the branch at or after begin_snapshot matters
	string range = "(f.end_snapshot IS NOT NULL AND (s.snapshot_id IS NULL OR s.snapshot_id >= f.end_snapshot)" +
	               retained_filter + ")";
	string unused = filter + removed_filter + range;
	if (!visibility_guard.empty()) {
		// the guard keeps what branches read, the delete files of a removed data file go with it
		unused = removed_filter + visibility_guard + " AND (" + filter + range + ")";
	}
	string snapshots = "{METADATA_CATALOG}.ducklake_snapshot";
	if (!snapshot_filter.empty()) {
		snapshots = "(SELECT snapshot_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE TRUE" + snapshot_filter + ")";
	}
	return StringUtil::Format(R"(
SELECT f.%s, f.table_id, f.path, f.path_is_relative, f.file_size_bytes
FROM %s f
ASOF LEFT JOIN %s s ON f.begin_snapshot <= s.snapshot_id
WHERE %s;)",
	                          file_id_column, file_source, snapshots, unused);
}

//! Keeps the rows no branch references through the source, whose alias v carries the branch of the reference
static string BranchReferenceGuard(const string &source, const string &reference, idx_t branch_id = 0) {
	return StringUtil::Format("NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_branch b WHERE b.branch_id <> "
	                          "%llu AND EXISTS (SELECT 1 FROM %s WHERE v.branch_id = b.branch_id AND %s))",
	                          branch_id, source, reference);
}

string DuckLakeMetadataManager::FileVisibilityGuard(const string &visibility_table, const string &file_id_column,
                                                    const string &alias, bool include_inherited) {
	vector<string> conjuncts;
	// an expiry of a branch removes the files that began on it, also once its branch row is gone
	auto own_segment = OwnSegmentFilter(alias + ".begin_segment");
	if (!own_segment.empty()) {
		conjuncts.push_back("TRUE" + own_segment);
	}
	if (!HasBranches()) {
		// the guard starts from the branch table, without branches it keeps nothing
		return StringUtil::Join(conjuncts, " AND ");
	}
	auto branch_id = transaction.GetCatalog().AttachedBranchId();
	conjuncts.push_back(BranchReferenceGuard(StringUtil::Format("{METADATA_CATALOG}.%s v", visibility_table),
	                                         StringUtil::Format("v.%s = %s.%s", file_id_column, alias, file_id_column),
	                                         branch_id));
	// a branch inherits the files of its parent through the cap of its chain
	vector<string> inherited;
	if (include_inherited) {
		for (auto &cap : LoadBranchCaps(branch_id)) {
			inherited.push_back(StringUtil::Format("(%s.begin_snapshot <= %llu AND (%s.end_snapshot IS NULL OR "
			                                       "%llu < %s.end_snapshot))",
			                                       alias, cap, alias, cap, alias));
		}
	}
	if (!inherited.empty()) {
		conjuncts.push_back("NOT (" + StringUtil::Join(inherited, " OR ") + ")");
	}
	return StringUtil::Join(conjuncts, " AND ");
}

string DuckLakeMetadataManager::CompactionBranchGuard(CompactionType type, TableIndex table_id) {
	if (!HasBranches()) {
		return string();
	}
	// a file an event of another branch references keeps its identity
	auto branch_id = transaction.GetCatalog().AttachedBranchId();
	auto guard = " AND " + BranchReferenceGuard("{METADATA_CATALOG}.ducklake_file_visibility v",
	                                            "v.data_file_id = data.data_file_id", branch_id);
	if (type != CompactionType::MERGE_ADJACENT_TABLES) {
		return guard;
	}
	// a merge drops the rows of its sources, so a file the delete files or inlined deletions of a branch name stays
	guard += " AND " + BranchReferenceGuard("{METADATA_CATALOG}.ducklake_delete_file_visibility v JOIN "
	                                        "{METADATA_CATALOG}.ducklake_delete_file d ON d.delete_file_id = "
	                                        "v.delete_file_id",
	                                        "d.data_file_id = data.data_file_id", branch_id);
	// the first inlined deletion of a branch creates the table without a snapshot of main, so no cached verdict decides
	auto inlined_table_name = InlinedFileDeletionTableName(table_id);
	if (CommittedInlinedDeletionTableExists(inlined_table_name)) {
		guard += " AND " + BranchReferenceGuard(StringUtil::Format("{METADATA_CATALOG}.%s v", inlined_table_name),
		                                        "v.file_id = data.data_file_id", branch_id);
	}
	return guard;
}

vector<DuckLakeSnapshotTagInfo> DuckLakeMetadataManager::GetSnapshotTags(bool with_snapshot_time) {
	auto &catalog = transaction.GetCatalog();
	if (!catalog.SupportsSnapshotTags()) {
		return vector<DuckLakeSnapshotTagInfo>();
	}
	// the tags born in the view of the attached chain, with the time of a target the view holds
	auto &chain = catalog.AttachedChain();
	auto live_tags = RowVisibility(chain, "tag", RowKind("snapshot_tag"), "");
	string time_column = "NULL";
	string time_join;
	if (with_snapshot_time) {
		time_column = "snap.snapshot_time";
		time_join = StringUtil::Format("\nLEFT JOIN {METADATA_CATALOG}.ducklake_snapshot snap ON snap.branch_id = "
		                               "tag.snapshot_branch_id AND snap.snapshot_id = tag.snapshot_id AND %s",
		                               ChainConjunct(chain, "snap", "snapshot_id"));
	}
	auto query = StringUtil::Format(R"(
SELECT tag.tag_name, tag.snapshot_id, %s, tag.begin_snapshot, tag.expires_at, tag.snapshot_branch_id, tag.branch_id
FROM {METADATA_CATALOG}.ducklake_snapshot_tag tag%s
WHERE %s
ORDER BY tag.begin_snapshot ASC, tag.tag_name ASC;)",
	                                time_column, time_join, live_tags);
	auto result = Query(query);
	result->ThrowIfError("Failed to get snapshot tags from DuckLake: ");
	auto &context = *transaction.GetConnection().context;
	vector<DuckLakeSnapshotTagInfo> tags;
	for (auto &row : *result) {
		DuckLakeSnapshotTagInfo tag;
		tag.name = row.GetValue<string>(0);
		tag.snapshot_id = row.GetValue<idx_t>(1);
		tag.snapshot_time = row.IsNull(2) ? Value(LogicalType::TIMESTAMP_TZ)
		                                  : row.GetBaseValue(2).CastAs(context, LogicalType::TIMESTAMP_TZ);
		tag.created_snapshot_id = row.GetValue<idx_t>(3);
		if (!row.IsNull(4)) {
			tag.expires_at = row.GetBaseValue(4).CastAs(context, LogicalType::TIMESTAMP_TZ);
		}
		tag.snapshot_branch_id = row.GetValue<idx_t>(5);
		tag.created_branch_id = row.GetValue<idx_t>(6);
		tags.push_back(std::move(tag));
	}
	return tags;
}

unique_ptr<DuckLakeSnapshotTagInfo> DuckLakeMetadataManager::GetTaggedSnapshot(const string &name) {
	for (auto &tag : GetSnapshotTags()) {
		if (StringUtil::CIEquals(tag.name, name)) {
			return make_uniq<DuckLakeSnapshotTagInfo>(tag);
		}
	}
	return nullptr;
}

idx_t DuckLakeMetadataManager::ResolveSnapshotVersion(const Value &version, idx_t newest_snapshot_id) {
	if (version.type().id() != LogicalTypeId::VARCHAR) {
		return version.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	}
	// a number in a string is a snapshot id, as before snapshot tags existed
	auto snapshot_id = DuckLakeUtil::TryParseSnapshotId(version);
	if (snapshot_id) {
		return snapshot_id->DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	}
	auto &name = StringValue::Get(version);
	// a live tag answers ahead of a branch of its name
	auto resolved = ResolveSnapshotTagName(name);
	if (!resolved.IsValid()) {
		resolved = ResolveBranchName(name, newest_snapshot_id, true);
	}
	if (!resolved.IsValid()) {
		ThrowUnknownSnapshotName(name);
	}
	return resolved.GetIndex();
}

optional_idx DuckLakeMetadataManager::ResolveSnapshotTagName(const string &name) {
	auto tagged = GetTaggedSnapshot(name);
	if (!tagged) {
		return optional_idx();
	}
	// a tag resolves when the attached branch reads the snapshot it names
	auto &chain = transaction.GetCatalog().AttachedChain();
	if (!chain.Contains(tagged->snapshot_branch_id, tagged->snapshot_id)) {
		if (tagged->snapshot_branch_id == 0) {
			throw InvalidInputException("Snapshot tag \"%s\" names snapshot %llu of main, which is newer than "
			                            "the snapshot the attached branch continues from",
			                            name, tagged->snapshot_id);
		}
		throw InvalidInputException("Snapshot tag \"%s\" names snapshot %llu of branch %llu, which the attached "
		                            "branch does not read",
		                            name, tagged->snapshot_id, tagged->snapshot_branch_id);
	}
	return tagged->snapshot_id;
}

bool DuckLakeMetadataManager::NamesAttachedBranch(const string &name,
                                                  const vector<DuckLakeBranchInfo> &branches) const {
	auto &catalog = transaction.GetCatalog();
	return catalog.OnBranch() && StringUtil::CIEquals(name, catalog.AttachedBranchName()) &&
	       DuckLakeBranchChain::FindBranch(branches, catalog.AttachedBranchId());
}

optional_idx DuckLakeMetadataManager::ResolveBranchName(const string &name, idx_t newest_snapshot_id,
                                                        bool ask_tags_again) {
	auto &catalog = transaction.GetCatalog();
	// a branch row without a name reads as an empty name, which names no branch
	if (!catalog.SupportsBranching() || name.empty()) {
		return optional_idx();
	}
	vector<DuckLakeBranchInfo> branches;
	idx_t branch_id = 0;
	if (!StringUtil::CIEquals(name, "main")) {
		branches = LoadBranches();
		auto branch = DuckLakeBranchChain::FindBranch(branches, name);
		if (NamesAttachedBranch(name, branches)) {
			// the name of the attach reads its head while the row of its id stands
			branch_id = catalog.AttachedBranchId();
		} else if (!branch) {
			return optional_idx();
		} else {
			branch_id = branch->branch_id;
		}
	}
	auto &attached_chain = catalog.AttachedChain();
	if (branch_id == attached_chain.BranchId()) {
		// the attached branch reads its head, which a request of a REST client can leave out
		return newest_snapshot_id == DConstants::INVALID_INDEX ? GetSnapshot()->snapshot_id : newest_snapshot_id;
	}
	if (branch_id == 0) {
		// a branch attach reads main up to the snapshot its chain continues from
		for (auto &segment : attached_chain.Segments()) {
			if (segment.branch_id == 0) {
				return segment.last_snapshot;
			}
		}
	} else {
		// another branch answers its head when the attached chain reads that snapshot
		auto head = GetHeadSnapshot(DuckLakeBranchChain::Resolve(branches, branch_id));
		if (ask_tags_again) {
			// a live tag listed between the two branch listings answers ahead of the branch
			auto tagged = ResolveSnapshotTagName(name);
			if (tagged.IsValid()) {
				return tagged;
			}
		}
		// the branches are listed again behind the head read, a row found now was there when the head was read
		branches = LoadBranches();
		auto branch = DuckLakeBranchChain::FindBranch(branches, branch_id);
		if (!branch || !StringUtil::CIEquals(branch->name, name)) {
			// the name left its row behind the first listing, the rows of now answer it
			return ResolveBranchName(name, newest_snapshot_id, ask_tags_again);
		}
		if (!head) {
			throw InvalidInputException("Branch \"%s\" holds no snapshot", name);
		}
		// a branch whose snapshot to continue from is gone is refused
		if (head->branch_id != branch_id && branch->parent_branch_snapshot != head->snapshot_id) {
			throw InvalidInputException("No snapshot found at version %s", name);
		}
		if (attached_chain.Contains(head->branch_id, head->snapshot_id)) {
			return head->snapshot_id;
		}
	}
	ThrowBranchNotAttached(name);
}

void DuckLakeMetadataManager::ThrowBranchNotAttached(const string &name) {
	throw NotImplementedException("Reading branch \"%s\" requires attaching it with the BRANCH option", name);
}

void DuckLakeMetadataManager::ThrowUnknownSnapshotName(const string &name) {
	if (transaction.GetCatalog().SupportsSnapshotTags()) {
		throw InvalidInputException("No snapshot tag with the name \"%s\" exists, nor does a branch", name);
	}
	throw InvalidInputException("No snapshot found at version %s", name);
}

string DuckLakeMetadataManager::EndSnapshotTagSql(const DuckLakeSnapshotTagInfo &tag,
                                                  const DuckLakeBranchChain &chain) {
	// the row is named by its birth, the collation of the catalog can fold names so they compare byte for byte
	auto filter = StringUtil::Format("%s = %s AND t.branch_id = %llu AND t.begin_snapshot = %d",
	                                 DuckLakeUtil::WithBinaryCollation("t.tag_name"), SQLString(tag.name),
	                                 tag.created_branch_id, tag.created_snapshot_id.GetIndex());
	return EndRows(chain, "snapshot_tag", filter);
}

string DuckLakeMetadataManager::WriteSnapshotTagChanges(const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &created,
                                                        const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &dropped,
                                                        const DuckLakeBranchChain &chain) {
	// the ends of the replaced tags come first, the new rows of the same names are born at the commit snapshot
	string result;
	for (auto &entry : dropped) {
		result += EndSnapshotTagSql(entry.second, chain);
	}
	for (auto &entry : created) {
		auto &tag = entry.second;
		auto expires_at = tag.expires_at.IsNull() ? string("NULL") : tag.expires_at.ToSQLString();
		result += StringUtil::Format("INSERT INTO {METADATA_CATALOG}.ducklake_snapshot_tag (tag_name, snapshot_id, "
		                             "snapshot_branch_id, begin_snapshot, expires_at, branch_id) VALUES (%s, %d, %d, "
		                             "{SNAPSHOT_ID}, %s, {BRANCH_ID});\n",
		                             SQLString(entry.first), tag.snapshot_id, tag.snapshot_branch_id, expires_at);
	}
	return result;
}

string DuckLakeMetadataManager::DeleteSnapshotsSql(const vector<DuckLakeSnapshotInfo> &snapshots, bool branch_aware,
                                                   const string &branch_id) {
	// the changes of expired snapshots are kept, so a transaction that started before them still conflicts
	auto snapshot_ids = StringUtil::Join(snapshots, snapshots.size(), ", ",
	                                     [](const DuckLakeSnapshotInfo &snapshot) { return to_string(snapshot.id); });
	auto sql = StringUtil::Format("DELETE FROM {METADATA_CATALOG}.ducklake_snapshot WHERE snapshot_id IN (%s)%s;\n",
	                              snapshot_ids, branch_aware ? " AND branch_id = " + branch_id : "");
	if (branch_aware) {
		// a merged snapshot takes the record of the id it had on its branch with it
		sql += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.ducklake_snapshot_remap WHERE new_snapshot_id IN "
		                          "(%s) AND branch_id = %s;\n",
		                          snapshot_ids, branch_id);
	}
	return sql;
}

void DuckLakeMetadataManager::DeleteSnapshots(const vector<DuckLakeSnapshotInfo> &snapshots, bool keep_inlined_rows) {
	auto &catalog = transaction.GetCatalog();
	auto result =
	    Execute(DeleteSnapshotsSql(snapshots, catalog.SupportsBranching(), to_string(catalog.AttachedBranchId())));
	result->ThrowIfError("Failed to delete snapshots in DuckLake: ");
	CleanupExpiredSnapshots(snapshots, keep_inlined_rows);
}

//! The version rows of the branch ended on it with no snapshot of the branch left between birth and end
static string UnreachableRowFilter(const DuckLakeMetadataManager::RowVisibilityKind &kind, const string &alias,
                                   const string &snapshot_filter, idx_t branch_id) {
	return StringUtil::Format(R"(%s.%s = %llu AND EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.ducklake_%s_visibility e
    WHERE e.branch_id = %llu AND %s AND e.row_branch_id = %llu AND e.row_snapshot = %s.%s
      AND NOT EXISTS (
        SELECT 1
        FROM {METADATA_CATALOG}.ducklake_snapshot
        WHERE snapshot_id >= %s.%s AND snapshot_id < e.end_snapshot%s
      )
))",
	                          alias, kind.branch_column, branch_id, kind.kind, branch_id, KeyMatches(kind, "e", alias),
	                          branch_id, alias, kind.begin_column, alias, kind.begin_column, snapshot_filter);
}

string DuckLakeMetadataManager::DeleteOrphanRowEndsSql(const RowVisibilityKind &kind) {
	return StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_%s_visibility AS e
WHERE NOT EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.%s r
    WHERE %s AND r.branch_id = e.row_branch_id AND r.begin_snapshot = e.row_snapshot
);)",
	                          kind.kind, RowTableName(kind.kind), KeyMatches(kind, "e", "r"));
}

void DuckLakeMetadataManager::DeleteOrphanRowEnds(const RowVisibilityKind &kind) {
	auto ends = Execute(DeleteOrphanRowEndsSql(kind));
	ends->ThrowIfError(StringUtil::Format("Failed to delete from ducklake_%s_visibility in DuckLake: ", kind.kind));
}

//! The payloads one probe of the inlined end sweep unions, the compound select limit of SQLite is 500
static constexpr idx_t SWEEP_PROBE_PAYLOADS = 200;

void DuckLakeMetadataManager::DeleteOrphanInlinedRowEnds(const set<idx_t> &table_ids,
                                                         const map<idx_t, vector<Identifier>> &payloads,
                                                         idx_t listed_snapshot, idx_t branch_id) {
	auto col_names = InlinedColNames();
	vector<idx_t> swept_tables;
	vector<string> versions;
	auto sweep = [&]() {
		if (swept_tables.empty()) {
			return;
		}
		// a version born after the listed snapshot can live in a payload the listing missed, its end waits
		// without a payload every end up to that snapshot goes, no version of the table is left
		vector<string> predicates {StringUtil::Format("e.row_snapshot <= %llu", listed_snapshot)};
		// one probe per group of payloads, a subquery per payload exceeds the expression depth of DuckDB
		for (idx_t group = 0; group < versions.size(); group += SWEEP_PROBE_PAYLOADS) {
			auto group_end = MinValue<idx_t>(group + SWEEP_PROBE_PAYLOADS, versions.size());
			vector<string> group_versions(versions.begin() + NumericCast<int64_t>(group),
			                              versions.begin() + NumericCast<int64_t>(group_end));
			predicates.push_back(StringUtil::Format(R"(NOT EXISTS (
    SELECT 1
    FROM (
        %s
    ) r
    WHERE r.table_id = e.table_id AND r.%s = e.row_id AND r.%s = e.row_branch_id AND r.%s = e.row_snapshot
))",
			                                        StringUtil::Join(group_versions, "\n        UNION ALL "),
			                                        col_names.row_id, col_names.branch_id, col_names.begin_snapshot));
		}
		auto ids = StringUtil::Join(swept_tables, swept_tables.size(), ", ",
		                            [](const idx_t &table_id) { return to_string(table_id); });
		auto ends = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility AS e
WHERE e.table_id IN (%s) AND e.branch_id = %llu AND e.row_branch_id = %llu AND %s;)",
		                                       ids, branch_id, branch_id, StringUtil::Join(predicates, " AND ")));
		ends->ThrowIfError("Failed to delete the ends of tables from ducklake_inlined_data_visibility in DuckLake: ");
		swept_tables.clear();
		versions.clear();
	};
	for (auto &table_id : table_ids) {
		auto entry = payloads.find(table_id);
		idx_t payload_count = entry == payloads.end() ? 0 : entry->second.size();
		// the tables of a statement share one probe, a table with more payloads than a probe has its own
		if (versions.size() + payload_count > SWEEP_PROBE_PAYLOADS || swept_tables.size() == SWEEP_PROBE_PAYLOADS) {
			sweep();
		}
		swept_tables.push_back(table_id);
		if (entry == payloads.end()) {
			continue;
		}
		for (auto &payload : entry->second) {
			versions.push_back(StringUtil::Format("SELECT %llu AS table_id, %s, %s, %s FROM {METADATA_CATALOG}.%s",
			                                      table_id, col_names.row_id, col_names.branch_id,
			                                      col_names.begin_snapshot, payload));
		}
	}
	sweep();
}

//! The kind whose version rows a catalog table holds, none for a table without versioned rows
static optional_ptr<const DuckLakeMetadataManager::RowVisibilityKind> V2_0RowCompanionKind(const string &table) {
	for (auto &kind : DuckLakeMetadataManager::RowVisibilityKinds()) {
		if (DuckLakeMetadataManager::RowTableName(kind.kind) == table) {
			return kind;
		}
	}
	return nullptr;
}

void DuckLakeMetadataManager::DeleteUnreachableInlinedRows() {
	bool row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	auto branch_id = transaction.GetCatalog().AttachedBranchId();
	auto snapshot_filter = AttachedSnapshotFilter();
	// read before the listing, so every payload of a version born up to this snapshot is listed
	idx_t listed_snapshot = 0;
	if (row_visibility) {
		listed_snapshot = transaction.GetSnapshot().snapshot_id;
	}
	// the tables that hold the rows of the attached branch, those of main and its own
	auto inlined_tables = ReadInlinedTableRegistrations({branch_id});
	auto col_names = InlinedColNames();
	// the payloads of a table, whose ends are swept over all of them
	map<idx_t, vector<Identifier>> table_payloads;
	for (auto &entry : inlined_tables) {
		auto &inlined_table_name = entry.second.table_name;
		if (row_visibility) {
			// a table of a branch carries the branch and the schema version of its registration in its name
			VerifyInlinedTableName(inlined_table_name, entry.first, entry.second.branch_id,
			                       entry.second.schema_version);
			table_payloads[entry.first.index].push_back(inlined_table_name);
		}
		unique_ptr<QueryResult> result;
		if (row_visibility) {
			// the versions of the branch no snapshot of it reads any more
			result = Execute(StringUtil::Format(
			    "DELETE FROM {METADATA_CATALOG}.%s AS r WHERE %s;", inlined_table_name,
			    UnreachableRowFilter(InlinedRowKind(inlined_table_name, col_names), "r", snapshot_filter, branch_id)));
		} else {
			result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE %s IS NOT NULL AND NOT EXISTS(
    SELECT snapshot_id
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE snapshot_id >= %s AND snapshot_id < %s
);)",
			                                    inlined_table_name, col_names.end_snapshot, col_names.begin_snapshot,
			                                    col_names.end_snapshot));
		}
		result->ThrowIfError(StringUtil::Format("Failed to delete from %s in DuckLake: ", inlined_table_name));
	}
	if (row_visibility) {
		// the tables with an end no snapshot of the branch spans any more, the range alone must not delete an end
		auto ended = Query(StringUtil::Format(R"(
SELECT DISTINCT e.table_id
FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility AS e
WHERE e.branch_id = %llu AND e.row_branch_id = %llu AND NOT EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE snapshot_id >= e.row_snapshot AND snapshot_id < e.end_snapshot%s
);)",
		                                      branch_id, branch_id, snapshot_filter));
		ended->ThrowIfError("Failed to list the tables with unreachable inlined ends for cleanup in DuckLake: ");
		set<idx_t> ended_tables;
		for (auto &row : *ended) {
			ended_tables.insert(row.GetValue<idx_t>(0));
		}
		// an end goes once its version left every payload of its table, an end beside its version stays
		// a table without a listed payload is gone, a cleanup that failed midway left its ends behind
		DeleteOrphanInlinedRowEnds(ended_tables, table_payloads, listed_snapshot, branch_id);
	}
}

//! Deletes the inlined deletions of the data files that left the catalog, on a branch those of the branch alone
static string DeleteUnlistedFileDeletionsSql(const DuckLakeCatalog &catalog, const Identifier &deletion_table) {
	string branch_filter;
	if (catalog.OnBranch()) {
		branch_filter = StringUtil::Format("d.branch_id = %llu AND ", catalog.AttachedBranchId());
	}
	return StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s AS d WHERE %sNOT EXISTS (SELECT 1 FROM "
	                          "{METADATA_CATALOG}.ducklake_data_file f WHERE f.data_file_id = d.file_id);\n",
	                          deletion_table, branch_filter);
}

void DuckLakeMetadataManager::DeleteUnlistedFileDeletions(const set<TableIndex> &table_ids) {
	string query;
	for (auto &table_id : table_ids) {
		query += DeleteUnlistedFileDeletionsSql(transaction.GetCatalog(), InlinedFileDeletionTableName(table_id));
	}
	// waiting for a transaction that holds these rows could end in a deadlock, so they are left to the next flush
	auto result = ExecuteWithoutWaiting(transaction.GetSnapshot(), query);
	result->ThrowIfError("Failed to delete old inlined file deletions in DuckLake: ");
}

void DuckLakeMetadataManager::DeleteExpiredFileDeletions() {
	if (expired_file_tables.empty()) {
		return;
	}
	// the inlined deletions of data files that left the catalog, from the deletion tables that exist now
	auto deletion_tables = ListInlinedDeletionTables();
	// in the order of the table ids, as the commit of a flush deletes from these tables
	string delete_file_deletions;
	for (auto &table_id : expired_file_tables) {
		auto deletion_table = InlinedFileDeletionTableName(table_id);
		if (deletion_tables.count(deletion_table.GetIdentifierName())) {
			delete_file_deletions += DeleteUnlistedFileDeletionsSql(transaction.GetCatalog(), deletion_table);
		}
	}
	expired_file_tables.clear();
	if (!delete_file_deletions.empty()) {
		auto result = Execute(transaction.GetSnapshot(), delete_file_deletions);
		result->ThrowIfError("Failed to delete old inlined file deletions in DuckLake: ");
	}
}

string DuckLakeMetadataManager::RewrittenFilesFilter() {
	// the quoted names of the changes are parsed, so a table name cannot spoof the rewrite marker
	auto result = Query(R"(
SELECT changes.snapshot_id, changes.changes_made
FROM {METADATA_CATALOG}.ducklake_snapshot_changes changes
JOIN {METADATA_CATALOG}.ducklake_snapshot snap ON snap.snapshot_id = changes.snapshot_id
WHERE changes.changes_made LIKE '%rewrite_delete:%')" +
	                    BranchLineageFilter("changes") + BranchLineageFilter("snap") + ";");
	result->ThrowIfError("Failed to get rewrite snapshots from DuckLake: ");
	string filter;
	for (auto &row : *result) {
		auto changes = SnapshotChangeInformation::ParseChangesMade(row.GetValue<string>(1));
		if (changes.tables_rewrite_delete.empty()) {
			continue;
		}
		filter += StringUtil::Format("\nAND NOT (f.end_snapshot = %d AND f.table_id IN (%s))", row.GetValue<idx_t>(0),
		                             GenerateIDList(changes.tables_rewrite_delete));
	}
	return filter;
}

void DuckLakeMetadataManager::CleanupExpiredSnapshots(const vector<DuckLakeSnapshotInfo> &snapshots,
                                                      bool keep_inlined_rows) {
	unique_ptr<QueryResult> result;
	bool row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	auto branch_id = transaction.GetCatalog().AttachedBranchId();
	auto snapshot_filter = AttachedSnapshotFilter();

	// get a list of tables that are no longer required after these deletions
	if (row_visibility) {
		// a table goes when every one of its version rows is unreachable
		result = Query(StringUtil::Format(R"(
SELECT DISTINCT t.table_id
FROM {METADATA_CATALOG}.ducklake_table t
WHERE %s AND NOT EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.ducklake_table t2
    WHERE t2.table_id = t.table_id AND NOT (%s)
);)",
		                                  UnreachableRowFilter(RowKind("table"), "t", snapshot_filter, branch_id),
		                                  UnreachableRowFilter(RowKind("table"), "t2", snapshot_filter, branch_id)));
	} else {
		result = Query(R"(
SELECT table_id
FROM {METADATA_CATALOG}.ducklake_table t
WHERE end_snapshot IS NOT NULL AND NOT EXISTS (
    SELECT snapshot_id
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE snapshot_id >= begin_snapshot AND snapshot_id < end_snapshot
)
AND NOT EXISTS (
    SELECT 1
    FROM {METADATA_CATALOG}.ducklake_table t2
    WHERE t2.table_id = t.table_id
      AND (t2.end_snapshot IS NULL OR  EXISTS (SELECT snapshot_id
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE  snapshot_id >= begin_snapshot AND snapshot_id < t2.end_snapshot))
  );)");
	}

	result->ThrowIfError("Failed to list the tables for cleanup in DuckLake: ");
	vector<TableIndex> cleanup_tables;
	for (auto &row : *result) {
		cleanup_tables.push_back(TableIndex(row.GetValue<idx_t>(0)));
	}
	auto deleted_table_ids = GenerateIDList(cleanup_tables);

	auto read_cleanup_files = [&](QueryResult &files, vector<TableIndex> &file_tables) {
		files.ThrowIfError("Failed to list the files for cleanup in DuckLake: ");
		vector<DuckLakeFileForCleanup> cleanup_files;
		vector<DuckLakePath> file_paths;
		for (auto &row : files) {
			DuckLakeFileForCleanup info;
			info.id = DataFileIndex(row.GetValue<idx_t>(0));
			file_tables.push_back(TableIndex(row.GetValue<idx_t>(1)));
			file_paths.push_back(ReadPath(row, 2));
			if (!row.IsNull(4)) {
				info.file_size_bytes = row.GetValue<idx_t>(4);
			}
			cleanup_files.push_back(std::move(info));
		}
		LoadTablePaths(file_tables);
		for (idx_t i = 0; i < cleanup_files.size(); i++) {
			cleanup_files[i].path = FromRelativePath(file_tables[i], file_paths[i]);
		}
		return cleanup_files;
	};
	auto schedule_file_size = transaction.GetCatalog().SchedulesFileSizes();
	auto schedule_for_cleanup = [&](const vector<DuckLakeFileForCleanup> &files) {
		vector<string> scheduled_deletions;
		for (auto &file : files) {
			auto path = GetRelativePath(file.path);
			scheduled_deletions.push_back(
			    schedule_file_size ? ScheduledDeletionTupleWithSize(file.id.index, path, file.file_size_bytes)
			                       : ScheduledDeletionTuple(file.id.index, path));
		}
		auto result = Execute(InsertValuesSql("ducklake_files_scheduled_for_deletion", scheduled_deletions));
		result->ThrowIfError("Failed to schedule files for clean-up in DuckLake: ");
	};

	// get a list of files that are no longer required after these deletions
	string table_id_filter;
	if (!deleted_table_ids.empty()) {
		table_id_filter = StringUtil::Format("f.table_id IN (%s) OR ", deleted_table_ids);
	}
	auto rewritten_files_filter = RewrittenFilesFilter();

	auto file_events = WritesFileVisibilityEvents();
	result = Query(UnusedFilesQuery(DataFiles(), "data_file_id", table_id_filter, rewritten_files_filter,
	                                FileVisibilityGuard("ducklake_file_visibility", "data_file_id"), snapshot_filter));
	vector<TableIndex> data_file_tables;
	auto cleanup_files = read_cleanup_files(*result, data_file_tables);
	expired_file_tables.insert(data_file_tables.begin(), data_file_tables.end());
	auto deleted_file_ids = GenerateIDList(cleanup_files);
	vector<string> tables_to_delete_from;
	if (!cleanup_files.empty()) {
		// delete the data files
		tables_to_delete_from = DataFileTables();
		if (file_events) {
			tables_to_delete_from.push_back("ducklake_file_visibility");
		}
		for (auto &delete_tbl : tables_to_delete_from) {
			result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE data_file_id IN (%s);
)",
			                                    delete_tbl, deleted_file_ids));
			result->ThrowIfError("Failed to delete old data file information in DuckLake: ");
		}
		schedule_for_cleanup(cleanup_files);
	}

	// get a list of delete files that are no longer required after these deletions
	string file_id_filter;
	if (!deleted_file_ids.empty()) {
		file_id_filter = StringUtil::Format("f.data_file_id IN (%s) OR ", deleted_file_ids);
	}

	result = Query(UnusedFilesQuery(DeleteFiles(), "delete_file_id", table_id_filter, rewritten_files_filter,
	                                FileVisibilityGuard("ducklake_delete_file_visibility", "delete_file_id"),
	                                snapshot_filter, file_id_filter));
	vector<TableIndex> delete_file_tables;
	auto cleanup_deletes = read_cleanup_files(*result, delete_file_tables);
	if (!cleanup_deletes.empty()) {
		result = Execute(DeleteDeleteFilesSql(GenerateIDList(cleanup_deletes), file_events));
		result->ThrowIfError("Failed to delete old delete file information in DuckLake: ");
		schedule_for_cleanup(cleanup_deletes);
	}

	// delete based on table id -> ducklake_table_stats, ducklake_table_column_stats, ducklake_partition_info
	if (!deleted_table_ids.empty()) {
		// Collect orphaned_inlined tables
		vector<Identifier> inlined_tables_to_drop;
		{
			auto result = Query(StringUtil::Format(R"(
SELECT table_name
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables
WHERE table_id IN (%s);)",
			                                       deleted_table_ids));
			result->ThrowIfError("Failed to read ducklake_inlined_data_tables for cleanup in DuckLake: ");
			for (auto &row : *result) {
				inlined_tables_to_drop.push_back(row.GetValue<Identifier>(0));
			}
		}
		for (auto &table_id : cleanup_tables) {
			inlined_tables_to_drop.push_back(InlinedFileDeletionTableName(table_id));
		}

		tables_to_delete_from = {
		    "ducklake_table",           "ducklake_table_stats",         "ducklake_table_column_stats",
		    "ducklake_partition_info",  "ducklake_partition_column",    "ducklake_column",
		    "ducklake_column_tag",      "ducklake_sort_info",           "ducklake_sort_expression",
		    "ducklake_schema_versions", "ducklake_inlined_data_tables", "ducklake_column_mapping"};
		if (row_visibility) {
			tables_to_delete_from.push_back("ducklake_table_visibility");
			tables_to_delete_from.push_back("ducklake_column_visibility");
			tables_to_delete_from.push_back("ducklake_column_tag_visibility");
			tables_to_delete_from.push_back("ducklake_inlined_data_visibility");
			tables_to_delete_from.push_back("ducklake_column_id_counter");
		}
		for (auto &delete_tbl : tables_to_delete_from) {
			auto result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE table_id IN (%s);)",
			                                         delete_tbl, deleted_table_ids));
			result->ThrowIfError("Failed to delete from " + delete_tbl + " in DuckLake: ");
		}
		auto options_result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_metadata
WHERE scope = 'table' AND scope_id IN (%s);)",
		                                                 deleted_table_ids));
		options_result->ThrowIfError("Failed to delete table options in DuckLake: ");

		// Drop orphaned inlined tables
		string drop_inlined_tables;
		for (auto &inlined_table_name : inlined_tables_to_drop) {
			drop_inlined_tables +=
			    StringUtil::Format("DROP TABLE IF EXISTS {METADATA_CATALOG}.%s;", inlined_table_name);
		}
		if (!drop_inlined_tables.empty()) {
			// a Postgres catalog sends the batch in one postgres_execute, so the drops are not bound one by one
			auto result = Execute(transaction.GetSnapshot(), drop_inlined_tables);
			result->ThrowIfError("Failed to drop inlined-data table in DuckLake: ");
		}
	}

	if (row_visibility) {
		// an expiry interrupted between the rows of a table and their ends cannot find the table again, so the ends
		// of the kinds keyed by a table go whenever their row is gone, the column tags with the unreachable tags below
		for (auto kind_name : {"table", "column", "partition", "sort"}) {
			DeleteOrphanRowEnds(RowKind(kind_name));
		}
	}

	// delete any views, schemas, macros, etc that are no longer referenced
	tables_to_delete_from = {"ducklake_schema", "ducklake_view", "ducklake_tag", "ducklake_macro"};
	if (transaction.GetCatalog().SupportsV1_1Metadata()) {
		tables_to_delete_from.insert(tables_to_delete_from.begin() + 2, "ducklake_view_column_tag");
	}
	if (transaction.GetCatalog().SupportsSnapshotTags()) {
		tables_to_delete_from.push_back("ducklake_snapshot_tag");
	}
	if (row_visibility) {
		// the overwritten tags of live columns
		tables_to_delete_from.push_back("ducklake_column_tag");
	}
	bool deleted_schemas = false;
	for (auto &delete_tbl : tables_to_delete_from) {
		unique_ptr<QueryResult> result;
		optional_ptr<const RowVisibilityKind> row_kind;
		if (row_visibility) {
			row_kind = V2_0RowCompanionKind(delete_tbl);
		}
		if (row_kind) {
			// the unreachable version rows go first, then the ends that named them
			result = Execute(StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s AS r WHERE %s;", delete_tbl,
			                                    UnreachableRowFilter(*row_kind, "r", snapshot_filter, branch_id)));
			result->ThrowIfError("Failed to delete from " + delete_tbl + " in DuckLake: ");
			DeleteOrphanRowEnds(*row_kind);
		} else {
			result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s
WHERE end_snapshot IS NOT NULL AND NOT EXISTS(
    SELECT snapshot_id
    FROM {METADATA_CATALOG}.ducklake_snapshot
    WHERE snapshot_id >= begin_snapshot AND snapshot_id < end_snapshot
);)",
			                                    delete_tbl));
			result->ThrowIfError("Failed to delete from " + delete_tbl + " in DuckLake: ");
		}
		if (delete_tbl == "ducklake_schema") {
			// a result without a row count is treated as a deletion
			deleted_schemas = true;
			for (auto &row : *result) {
				deleted_schemas = row.GetValue<int64_t>(0) > 0;
			}
		}
	}
	if (deleted_schemas) {
		auto options_result = Execute(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_metadata
WHERE scope = 'schema' AND NOT EXISTS(
    SELECT schema_id
    FROM {METADATA_CATALOG}.ducklake_schema
    WHERE schema_id = scope_id
);)");
		options_result->ThrowIfError("Failed to delete schema options in DuckLake: ");
	}

	// after the drop block, so the inlined tables of dropped tables are unregistered and need no table_id filter
	if (!keep_inlined_rows) {
		DeleteUnreachableInlinedRows();
		DeleteExpiredFileDeletions();
	}

	// clean up macro implementation and parameters for deleted macros
	tables_to_delete_from = {"ducklake_macro_impl", "ducklake_macro_parameters"};
	for (auto &delete_tbl : tables_to_delete_from) {
		auto result = Execute(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.%s tbl
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_macro m
    WHERE m.macro_id = tbl.macro_id
);)",
		                                         delete_tbl));
		result->ThrowIfError("Failed to delete from " + delete_tbl + " in DuckLake: ");
	}

	auto &catalog = transaction.GetCatalog();

	// clean up name mappings for deleted column mappings
	{
		auto result = Query(R"(
SELECT DISTINCT tbl.mapping_id
FROM {METADATA_CATALOG}.ducklake_name_mapping tbl
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_column_mapping m
    WHERE m.mapping_id = tbl.mapping_id
);)");
		result->ThrowIfError("Failed to list deleted name mappings in DuckLake: ");
		for (auto &row : *result) {
			transaction.DeferNameMapCacheInvalidation(MappingIndex(row.GetValue<idx_t>(0)));
		}

		result = Execute(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_name_mapping tbl
WHERE NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_column_mapping m
    WHERE m.mapping_id = tbl.mapping_id
);)");
		result->ThrowIfError("Failed to delete from ducklake_name_mapping in DuckLake: ");
	}

	unordered_set<idx_t> expired_next_file_ids;
	for (auto &snapshot : snapshots) {
		expired_next_file_ids.insert(snapshot.next_file_id);
	}
	catalog.InvalidateTableStatsCaches(expired_next_file_ids);
	ClearCache();
}

string DuckLakeMetadataManager::GenerateDeleteFlushedInlinedData(
    const vector<FlushedInlinedTableInfo> &flushed_tables,
    const map<TableIndex, FlushedInlinedFileDeletions> &flushed_file_deletions,
    const identifier_set_t &deleted_payloads, const DuckLakeInlinedColNames &col_names, bool row_visibility,
    bool on_branch) {
	string result;
	for (auto &flushed : flushed_tables) {
		if (!flushed.wrote_files) {
			// a concurrent schema change can drop an inlined table without rows
			continue;
		}
		auto &table_name = flushed.inlined_table.table_name;
		if (!row_visibility) {
			// rows that ended after the flush were deleted by this transaction and are not flushed
			result +=
			    StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE %s <= %d AND (%s IS NULL OR %s <= %d);\n",
			                       table_name, col_names.begin_snapshot, flushed.flush_snapshot_id,
			                       col_names.end_snapshot, col_names.end_snapshot, flushed.flush_snapshot_id);
			continue;
		}
		// the ends of the branch up to the flush go first, the delete file of the flushed file dates by them
		auto kind = InlinedRowKind(table_name, col_names);
		result += StringUtil::Format(R"(DELETE FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility AS e
WHERE e.branch_id = {BRANCH_ID} AND e.end_snapshot <= %d AND EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.%s d
    WHERE %s AND d.%s = e.row_branch_id AND d.%s = e.row_snapshot);
)",
		                             flushed.flush_snapshot_id, table_name, KeyMatches(kind, "e", "d"),
		                             col_names.branch_id, col_names.begin_snapshot);
		if (!flushed.rehomed_ends.empty()) {
			// the ends of other branches on the moved versions, rehomed as deletion rows of the written files
			vector<string> ends;
			for (auto &end : flushed.rehomed_ends) {
				ends.push_back(StringUtil::Format("(%d, %d, %d)", end.branch_id, end.row_id, end.row_snapshot));
			}
			result += ChunkValuesStatements(ends, [&](const string &values) {
				// the keys name a CTE, SQLite has no column list on a derived table
				return StringUtil::Format(R"(WITH ends(branch_id, row_id, row_snapshot) AS (VALUES %s)
DELETE FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility
WHERE table_id = %d AND row_branch_id = {BRANCH_ID}
  AND (branch_id, row_id, row_snapshot) IN (SELECT branch_id, row_id, row_snapshot FROM ends);
)",
				                          values, InlinedTableId(table_name));
			});
		}
		string later_ends;
		if (deleted_payloads.count(table_name)) {
			// the versions this commit deleted were not flushed and stay with their end at the commit snapshot
			later_ends = StringUtil::Format(R"( AND NOT EXISTS (
    SELECT 1 FROM {METADATA_CATALOG}.ducklake_inlined_data_visibility e
    WHERE e.branch_id = {BRANCH_ID} AND %s AND e.row_branch_id = d.%s AND e.row_snapshot = d.%s)"
			                                " AND e.end_snapshot > %d)",
			                                KeyMatches(kind, "e", "d"), col_names.branch_id, col_names.begin_snapshot,
			                                flushed.flush_snapshot_id);
		}
		result += StringUtil::Format(
		    "DELETE FROM {METADATA_CATALOG}.%s AS d WHERE d.%s = {BRANCH_ID} AND d.%s <= %d%s;\n", table_name,
		    col_names.branch_id, col_names.begin_snapshot, flushed.flush_snapshot_id, later_ends);
	}
	// inherited deletions stay inlined until the branch that wrote them flushes
	auto branch_filter = row_visibility ? "branch_id = {BRANCH_ID} AND " : "";
	for (auto &flushed : flushed_file_deletions) {
		string file_filter;
		if (on_branch) {
			// the deletions of a branch on a data file that ended in its view stay inlined
			file_filter = " AND file_id IN (" + GenerateIDList(flushed.second.data_files) + ")";
		}
		result += StringUtil::Format("DELETE FROM {METADATA_CATALOG}.%s WHERE %sbegin_snapshot <= %d%s;\n",
		                             InlinedFileDeletionTableName(flushed.first), branch_filter,
		                             flushed.second.flush_snapshot_id, file_filter);
	}
	return result;
}

string DuckLakeMetadataManager::InsertNewSchema(const DuckLakeSnapshot &snapshot, const set<TableIndex> &table_ids,
                                                bool write_branch_id) {
	if (table_ids.empty()) {
		return {};
	}
	string result;
	for (auto &table_id : table_ids) {
		result += StringUtil::Format(R"(INSERT INTO {METADATA_CATALOG}.ducklake_schema_versions VALUES (%d,%d,%d%s);)",
		                             snapshot.snapshot_id, snapshot.schema_version, table_id.index,
		                             write_branch_id ? StringUtil::Format(", %llu", snapshot.branch_id) : "");
	}
	return result;
}

//! The tables with more live files than the bound, counted through the events alone unless the files are filtered
static string TablesWithLiveFilesQuery(bool main_events, const string &file_source, const string &visibility_table,
                                       idx_t more_than, const string &file_filter) {
	if (main_events && file_filter.empty()) {
		// an add event of main counts a file in, its delete event counts it out again
		return StringUtil::Format("SELECT table_id FROM {METADATA_CATALOG}.%s WHERE branch_id = 0 GROUP BY table_id "
		                          "HAVING SUM(CASE WHEN is_delete THEN -1 ELSE 1 END) > %d",
		                          visibility_table, more_than);
	}
	return StringUtil::Format(
	    "SELECT table_id FROM %s WHERE end_snapshot IS NULL%s GROUP BY table_id HAVING COUNT(*) > %d", file_source,
	    file_filter, more_than);
}

unordered_set<idx_t>
DuckLakeMetadataManager::GetTablesWithMergeCandidates(const DuckLakeMergeAdjacentOptions &options) {
	// a merge needs two live files of a table within the size bounds of the call
	auto file_filter = FileSizeFilter("file_size_bytes", options.min_file_size, options.max_file_size);
	auto on_branch = transaction.GetCatalog().OnBranch();
	auto result =
	    Query(TablesWithLiveFilesQuery(WritesFileVisibilityEvents() && !on_branch, DataFiles(),
	                                   "ducklake_file_visibility", 1, file_filter + OwnSegmentFilter("begin_segment")));
	result->ThrowIfError("Failed to get the tables with merge candidates from DuckLake: ");
	unordered_set<idx_t> table_ids;
	for (auto &row : *result) {
		table_ids.insert(row.GetValue<idx_t>(0));
	}
	return table_ids;
}

unordered_set<idx_t> DuckLakeMetadataManager::GetTablesWithRewriteCandidates(const vector<TableIndex> &table_ids) {
	auto on_branch = transaction.GetCatalog().OnBranch();
	auto result = Query(TablesWithLiveFilesQuery(WritesFileVisibilityEvents() && !on_branch, DeleteFiles(),
	                                             "ducklake_delete_file_visibility", 0, string()));
	result->ThrowIfError("Failed to get the tables with rewrite candidates from DuckLake: ");
	unordered_set<idx_t> candidates;
	for (auto &row : *result) {
		candidates.insert(row.GetValue<idx_t>(0));
	}
	// inlined deletions live in a table per data table, listed once
	auto inlined_deletion_tables = InlinedDeletionTables();
	for (auto &table_id : table_ids) {
		if (transaction.HasLocalDeletes(table_id) || transaction.HasLocalInlinedFileDeletes(table_id) ||
		    inlined_deletion_tables->count(InlinedFileDeletionTableName(table_id).GetIdentifierName())) {
			candidates.insert(table_id.index);
		}
	}
	return candidates;
}

vector<DuckLakeTableSizeInfo> DuckLakeMetadataManager::GetTableSizes(DuckLakeSnapshot snapshot) {
	vector<DuckLakeTableSizeInfo> table_sizes;
	auto row_visibility = transaction.GetCatalog().SupportsRowVisibility();
	auto &chain = transaction.GetCatalog().AttachedChain();
	// a branch counts the delete file its scan reads per data file, the chosen one of a data file of its view
	auto delete_files = DeleteFiles();
	if (chain.OnBranch()) {
		auto live_data_file = StringUtil::Format(
		    "EXISTS (SELECT 1 FROM %s data WHERE data.data_file_id = del_src.data_file_id AND {SNAPSHOT_ID} >= "
		    "data.begin_snapshot AND ({SNAPSHOT_ID} < data.end_snapshot OR data.end_snapshot IS NULL))",
		    DataFiles());
		delete_files = "(" +
		               ChosenDeleteFiles(chain, DeleteFiles(),
		                                 "{SNAPSHOT_ID} >= del_src.begin_snapshot AND ({SNAPSHOT_ID} < "
		                                 "del_src.end_snapshot OR del_src.end_snapshot IS NULL) AND " +
		                                     live_data_file) +
		               ")";
	}
	auto result = Query(snapshot, StringUtil::Format(R"(
SELECT
	schema_id, table_id, table_name, table_uuid,
	data_file_info.file_count AS data_file_count,
	data_file_info.total_file_size AS data_total_size,
	delete_file_info.file_count AS delete_file_count,
	delete_file_info.total_file_size AS delete_total_size
FROM {METADATA_CATALOG}.ducklake_table tbl, LATERAL (
	SELECT COUNT(*) file_count, SUM(file_size_bytes) total_file_size
	FROM %s df
	WHERE df.table_id = tbl.table_id AND {SNAPSHOT_ID} >= begin_snapshot AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL)
) data_file_info, LATERAL (
	SELECT COUNT(*) file_count, SUM(file_size_bytes) total_file_size
	FROM %s df
	WHERE df.table_id = tbl.table_id AND {SNAPSHOT_ID} >= begin_snapshot AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL)
) delete_file_info
WHERE %s
)",
	                                                 DataFiles(), delete_files,
	                                                 LiveRowFilter(row_visibility, chain, "tbl", "table")));
	for (auto &row : *result) {
		DuckLakeTableSizeInfo table_size;
		table_size.schema_id = SchemaIndex(row.GetValue<idx_t>(0));
		table_size.table_id = TableIndex(row.GetValue<idx_t>(1));
		table_size.table_name = row.GetValue<string>(2);
		table_size.table_uuid = row.GetValue<string>(3);
		TryReadValue(row, 4, table_size.file_count);
		TryReadValue(row, 5, table_size.file_size_bytes);
		TryReadValue(row, 6, table_size.delete_file_count);
		TryReadValue(row, 7, table_size.delete_file_size_bytes);
		table_sizes.push_back(std::move(table_size));
	}
	return table_sizes;
}

static void ConfigOptionScope(const DuckLakeConfigOption &option, string &scope, string &scope_id,
                              string &scope_filter) {
	if (option.table_id.IsValid()) {
		scope = "'table'";
		scope_id = to_string(option.table_id.index);
		scope_filter = StringUtil::Format("scope = 'table' AND scope_id = %d", option.table_id.index);
	} else if (option.schema_id.IsValid()) {
		scope = "'schema'";
		scope_id = to_string(option.schema_id.index);
		scope_filter = StringUtil::Format("scope = 'schema' AND scope_id = %d", option.schema_id.index);
	} else {
		scope = "NULL";
		scope_id = "NULL";
		scope_filter = "scope IS NULL";
	}
}

bool DuckLakeMetadataManager::ResetConfigOption(const DuckLakeConfigOption &option) {
	string scope;
	string scope_id;
	string scope_filter;
	ConfigOptionScope(option, scope, scope_id, scope_filter);
	auto result = Query(StringUtil::Format(R"(
DELETE FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = %s AND %s
)",
	                                       SQLString(option.option.key), scope_filter));
	result->ThrowIfError("Failed to reset config option in DuckLake: ");
	return result->Fetch()->GetValue(0, 0).GetValue<idx_t>() > 0;
}

idx_t DuckLakeMetadataManager::ConfigOptionRowCount(const DuckLakeConfigOption &option,
                                                    optional_ptr<const string> value) {
	string scope;
	string scope_id;
	string scope_filter;
	ConfigOptionScope(option, scope, scope_id, scope_filter);
	if (value) {
		scope_filter += StringUtil::Format(" AND value = %s", SQLString(*value));
	}
	auto result = Query(StringUtil::Format(R"(
SELECT COUNT(*)
FROM {METADATA_CATALOG}.ducklake_metadata
WHERE key = %s AND %s
)",
	                                       SQLString(option.option.key), scope_filter));
	result->ThrowIfError("Failed to read config option from DuckLake: ");
	return result->Fetch()->GetValue(0, 0).GetValue<idx_t>();
}

//! The metadata tables whose rows store a path, with the column that names the row
static constexpr const char *PATH_TABLES[][2] = {{"ducklake_schema", "schema_id"},
                                                 {"ducklake_table", "table_id"},
                                                 {"ducklake_data_file", "data_file_id"},
                                                 {"ducklake_delete_file", "delete_file_id"},
                                                 {"ducklake_files_scheduled_for_deletion", "data_file_id"}};
//! The first tables store the path of a folder, the others the path of a file
static constexpr idx_t FOLDER_PATH_TABLES = 2;
static constexpr idx_t SCHEDULED_FILES_TABLE = 4;

//! A row of these tables with the paths that its file can have in the new folder
struct MovedFileRow {
	idx_t table_index;
	string id_and_path;
	vector<string> new_paths;
	bool compare_size;
	int64_t file_size;
};

void DuckLakeMetadataManager::UpdateMovedFilePaths(bool as_spelled) {
	vector<string> absolute_paths;
	for (auto &table : PATH_TABLES) {
		auto table_index = absolute_paths.size();
		// a folder has no size, and an older catalog does not store the size of a scheduled file
		auto has_size = table_index >= FOLDER_PATH_TABLES &&
		                (table_index != SCHEDULED_FILES_TABLE || transaction.GetCatalog().SchedulesFileSizes());
		absolute_paths.push_back(StringUtil::Format("SELECT %llu AS table_index, %s AS row_id, path, %s AS file_size "
		                                            "FROM {METADATA_CATALOG}.%s WHERE NOT path_is_relative",
		                                            table_index, table[1],
		                                            has_size ? "COALESCE(file_size_bytes, -1)" : "-1", table[0]));
	}
	auto new_path = StorePath(transaction.GetCatalog().DataPath());
	// a server can compare text under another default collation
	auto stored_path = DuckLakeUtil::WithBinaryCollation("if(suffix(value, '/'), value, value || '/')");
	auto query = StringUtil::Format(R"(
SELECT table_index, row_id, path, old_path, file_size FROM (%s) paths,
(SELECT %s AS old_path FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL) stored
WHERE path IS NOT NULL AND old_path <> %s
)",
	                                StringUtil::Join(absolute_paths, " UNION ALL "), stored_path, SQLString(new_path));
	auto rows = Query(query);
	rows->ThrowIfError("Failed to read the absolute paths below the data path from DuckLake: ");
	auto &fs = GetFileSystem();
	unordered_map<string, string> directories;
	auto canonical_path = [&](const string &path) {
		// the names of one store begin with the same letter, as in s3:// and s3a://
		auto store = StringUtil::Lower(path.substr(0, DuckLakeUtil::IsRemotePath(path) ? 1 : 0));
		return store + StorePath(CanonicalFilePath(path, directories, true), DuckLakeUtil::PathSeparator(fs, path));
	};
	// DuckDB writes files to a remote data path without its empty parts, so rows can have it in both forms
	auto folder_path = [&](const string &path) {
		return as_spelled || !DuckLakeUtil::IsRemotePath(path) ? path : Path::Normalize(path);
	};
	auto new_folder = folder_path(new_path);
	string old_folder;
	string canonical_folder;
	vector<MovedFileRow> file_rows;
	for (auto &row : *rows) {
		auto table_index = row.GetValue<idx_t>(0);
		auto path = row.GetValue<string>(2);
		if (old_folder.empty()) {
			auto old_path = row.GetValue<string>(3);
			old_folder = folder_path(old_path);
			canonical_folder = DuckLakeUtil::NormalizeDataPath(canonical_path(old_folder), "/");
			if (!as_spelled && (old_folder != old_path || new_folder != new_path)) {
				UpdateMovedFilePaths(true);
			}
		}
		bool in_folder = StringUtil::StartsWith(path, old_folder);
		auto name = in_folder ? path.substr(old_folder.size()) : path;
		auto normal_name = in_folder ? Path::Normalize("./" + name) : "..";
		vector<string> new_paths;
		if (!StringUtil::StartsWith(normal_name, "..")) {
			new_paths.push_back(new_folder + name);
		}
		if (new_paths.empty() || (name != normal_name && !DuckLakeUtil::IsRemotePath(path))) {
			// the text leads out of the folder, spells it in another way or has parts that a bucket does not resolve
			auto file = canonical_path(path);
			if (StringUtil::StartsWith(file, canonical_folder)) {
				new_paths.push_back(new_folder + file.substr(canonical_folder.size()));
			}
		}
		if (new_paths.empty()) {
			continue;
		}
		if (table_index < FOLDER_PATH_TABLES) {
			throw NotImplementedException("The data_path option cannot be set while a schema or table has an absolute "
			                              "path below the stored data path, got \"%s\"",
			                              path);
		}
		if (transaction.GetLocalChanges().HasDeleteFileFor(LoadPath(path))) {
			// the transaction finds its deletes by the path of the file
			throw InvalidInputException(
			    "The data_path option cannot be set in a transaction that deleted rows from the "
			    "added file \"%s\". Commit the deletes first",
			    path);
		}
		// a cleanup of another transaction still reads the old path
		for (auto &moved_path : new_paths) {
			transaction.AddMovedFile(LoadPath(moved_path));
		}
		// ".." behind a link leads to another file when the link did not move
		file_rows.push_back({table_index, StringUtil::Format("%llu, %s", row.GetValue<idx_t>(1), SQLString(path)),
		                     std::move(new_paths), StringUtil::Contains("/" + name, "/../"), row.GetValue<int64_t>(4)});
	}
	if (file_rows.empty()) {
		return;
	}
	unordered_set<string> remote_files;
	if (DuckLakeUtil::IsRemotePath(new_folder)) {
		// one request lists many files
		for (auto &file : fs.GlobFiles(new_folder + "**", FileGlobOptions::ALLOW_EMPTY)) {
			remote_files.insert(CanonicalFilePath(file.path));
		}
	}
	map<idx_t, vector<string>> moved_rows;
	for (auto &row : file_rows) {
		for (auto &path : row.new_paths) {
			if (DuckLakeUtil::IsRemotePath(path) ? !remote_files.count(CanonicalFilePath(path))
			                                     : !fs.FileExists(LoadPath(path))) {
				continue;
			}
			if (row.compare_size) {
				auto stats = fs.GetStatsIfExists(LoadPath(path));
				if (!stats || stats->file_size != row.file_size) {
					continue;
				}
			}
			moved_rows[row.table_index].push_back(StringUtil::Format("(%s, %s)", row.id_and_path, SQLString(path)));
			break;
		}
	}
	if (moved_rows.empty()) {
		return;
	}
	string updates;
	for (auto &entry : moved_rows) {
		auto &table = PATH_TABLES[entry.first];
		updates += ChunkValuesStatements(entry.second, [&](const string &values) {
			return StringUtil::Format("WITH moved_files(moved_id, old_path, moved_path) AS (VALUES %s) "
			                          "UPDATE {METADATA_CATALOG}.%s SET path = moved_path FROM moved_files "
			                          "WHERE %s = moved_id AND path = old_path AND NOT path_is_relative;\n",
			                          values, table[0], table[1]);
		});
	}
	// with a snapshot Postgres runs the batch on the server
	Execute(DuckLakeSnapshot(), updates)->ThrowIfError("Failed to store the paths of moved files in DuckLake: ");
}

idx_t DuckLakeMetadataManager::SetConfigOption(const DuckLakeConfigOption &option) {
	auto &option_key = option.option.key;
	auto &option_value = option.option.value;
	if (option_key == "data_path") {
		// before the option, whose row still holds the path that the files moved from
		UpdateMovedFilePaths();
	}
	string scope;
	string scope_id;
	string scope_filter;
	ConfigOptionScope(option, scope, scope_id, scope_filter);
	// check if the option already exists
	auto count = ConfigOptionRowCount(option);
	unique_ptr<QueryResult> result;
	if (count == 0) {
		// option does not yet exist - insert the value
		result = Execute(StringUtil::Format(R"(
INSERT INTO {METADATA_CATALOG}.ducklake_metadata VALUES (%s, %s, %s, %s)
)",
		                                    SQLString(option_key), SQLString(option_value), scope, scope_id));
	} else {
		// update the option, or insert it when another commit removed it under READ COMMITTED
		result = Execute(StringUtil::Format(R"(
UPDATE {METADATA_CATALOG}.ducklake_metadata SET value=%s WHERE key=%s AND %s;
INSERT INTO {METADATA_CATALOG}.ducklake_metadata SELECT %s, %s, %s, %s
WHERE NOT EXISTS (SELECT 1 FROM {METADATA_CATALOG}.ducklake_metadata WHERE key=%s AND %s);
)",
		                                    SQLString(option_value), SQLString(option_key), scope_filter,
		                                    SQLString(option_key), SQLString(option_value), scope, scope_id,
		                                    SQLString(option_key), scope_filter));
	}
	result->ThrowIfError("Failed to insert config option in DuckLake: ");
	return count == 0 ? 1 : count;
}

bool DuckLakeMetadataManager::IsEncrypted() const {
	return transaction.GetCatalog().Encryption() == DuckLakeEncryption::ENCRYPTED;
}

} // namespace duckdb
