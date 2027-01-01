#include "storage/ducklake_catalog.hpp"
#include "duckdb/logging/logger.hpp"
#include "rest/ducklake_rest_client.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include "common/ducklake_types.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "storage/ducklake_initializer.hpp"
#include "storage/ducklake_metadata_profile.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_blocks.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_transaction_state.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/function/macro_function.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "storage/ducklake_macro_entry.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

namespace {

idx_t EstimateStringMemory(const string &value) {
	return sizeof(string) + value.length();
}

//! Bookkeeping and rounding of the allocator for each heap allocation
constexpr idx_t ALLOCATION_OVERHEAD = 2 * sizeof(void *);
//! Memory of a std::map or std::unordered_map node besides its key and value
constexpr idx_t MAP_NODE_OVERHEAD = 3 * sizeof(void *) + ALLOCATION_OVERHEAD;

idx_t EstimateValueMemory(const Value &value);

idx_t EstimateChildValueMemory(const vector<Value> &children) {
	idx_t estimate = 0;
	for (const auto &child : children) {
		estimate += sizeof(Value) + EstimateValueMemory(child);
	}
	return estimate;
}

idx_t EstimateValueMemory(const Value &value) {
	if (value.IsNull()) {
		return 0;
	}
	switch (value.type().InternalType()) {
	case PhysicalType::VARCHAR:
		return EstimateStringMemory(StringValue::Get(value));
	case PhysicalType::STRUCT:
		return EstimateChildValueMemory(StructValue::GetChildren(value));
	case PhysicalType::LIST:
		return EstimateChildValueMemory(ListValue::GetChildren(value));
	default:
		return 0;
	}
}

idx_t EstimateIdentifierMemory(const vector<Identifier> &names) {
	idx_t estimate = 0;
	for (const auto &name : names) {
		estimate += EstimateStringMemory(name.GetIdentifierName());
	}
	return estimate;
}

idx_t EstimateExpressionMemory(const ParsedExpression &expression) {
	// the largest expression node stands in for all of them
	idx_t estimate = sizeof(FunctionExpression) + ALLOCATION_OVERHEAD;
	// an unaliased expression has an unset alias, which has no name to read
	estimate += expression.GetAlias().size();
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		estimate += expression.Cast<ConstantExpression>().GetLiteral().text.size();
		break;
	case ExpressionClass::COLUMN_REF:
		estimate += EstimateIdentifierMemory(expression.Cast<ColumnRefExpression>().ColumnNames());
		break;
	case ExpressionClass::FUNCTION: {
		auto &function = expression.Cast<FunctionExpression>();
		estimate += EstimateIdentifierMemory(function.GetQualifiedName().Path());
		for (const auto &argument : function.GetArguments()) {
			estimate += sizeof(FunctionArgument) + argument.GetName().size();
		}
		break;
	}
	case ExpressionClass::TYPE:
		estimate += EstimateIdentifierMemory(expression.Cast<TypeExpression>().GetQualifiedName().Path());
		break;
	case ExpressionClass::CAST:
		// the iterator skips the target type of a cast
		estimate += EstimateExpressionMemory(expression.Cast<CastExpression>().TargetType());
		break;
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { estimate += EstimateExpressionMemory(child); });
	return estimate;
}

idx_t EstimateTypeInfoMemory(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARIANT:
	case LogicalTypeId::STRUCT: {
		idx_t estimate = sizeof(StructTypeInfo);
		for (const auto &child : StructType::GetChildTypes(type)) {
			estimate += sizeof(child) + child.first.size() + EstimateTypeInfoMemory(child.second);
		}
		return estimate;
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		return sizeof(ListTypeInfo) + EstimateTypeInfoMemory(ListType::GetChildType(type));
	default:
		return type.HasParameters() ? sizeof(LogicalTypeInfo) : 0;
	}
}

idx_t EstimateFieldIdMemory(const DuckLakeFieldId &field_id) {
	idx_t estimate = sizeof(DuckLakeFieldId) + ALLOCATION_OVERHEAD + field_id.Name().size();
	estimate += sizeof(unique_ptr<DuckLakeFieldId>);
	estimate += sizeof(FieldIndex) + sizeof(const_reference<DuckLakeFieldId>) + MAP_NODE_OVERHEAD;
	auto &column_data = field_id.GetColumnData();
	estimate += EstimateValueMemory(column_data.initial_default);
	if (column_data.default_value) {
		estimate += EstimateExpressionMemory(*column_data.default_value);
	}
	for (const auto &child : field_id.Children()) {
		estimate += EstimateFieldIdMemory(*child);
		estimate += EstimateStringMemory(child->Name().GetIdentifierName()) + sizeof(idx_t) + MAP_NODE_OVERHEAD;
	}
	return estimate;
}

idx_t EstimateTagMemory(const Value &comment, const InsertionOrderPreservingMap<string> &tags) {
	idx_t estimate = EstimateValueMemory(comment);
	for (auto &tag : tags) {
		estimate += EstimateStringMemory(tag.first);
		estimate += EstimateStringMemory(tag.second);
	}
	return estimate;
}

idx_t EstimateColumnMemory(const ColumnDefinition &column) {
	auto &name = column.Name().GetIdentifierName();
	idx_t estimate = sizeof(ColumnDefinition) + name.size() + sizeof(idx_t);
	estimate += EstimateStringMemory(name) + sizeof(column_t) + MAP_NODE_OVERHEAD;
	estimate += EstimateTagMemory(column.Comment(), column.Tags());
	if (column.HasDefaultValue()) {
		estimate += EstimateExpressionMemory(column.DefaultValue());
	}
	return estimate;
}

idx_t EstimateTableEntryMemory(const DuckLakeTableEntry &table) {
	idx_t estimate = sizeof(DuckLakeTableEntry);
	estimate += table.GetTableUUID().size();
	estimate += table.DataPath().size();

	estimate += EstimateTagMemory(table.comment, table.tags);
	for (const auto &column : table.GetColumns().Logical()) {
		estimate += EstimateColumnMemory(column);
	}
	estimate += table.GetConstraints().size() * sizeof(Constraint);
	for (const auto &field_id : table.GetFieldData().GetFieldIds()) {
		// the column type shares its type info with the field id
		estimate += EstimateFieldIdMemory(*field_id) + EstimateTypeInfoMemory(field_id->Type());
	}
	estimate += table.GetInlinedDataTables().size() * sizeof(DuckLakeInlinedTableInfo);
	for (const auto &inlined_table : table.GetInlinedDataTables()) {
		estimate += EstimateStringMemory(inlined_table.table_name.GetIdentifierName());
	}
	auto partition = table.GetPartitionData();
	if (partition) {
		estimate += sizeof(DuckLakePartition) + partition->fields.size() * sizeof(DuckLakePartitionField);
	}
	auto sort = table.GetSortData();
	if (sort) {
		estimate += sizeof(DuckLakeSort) + sort->fields.size() * sizeof(DuckLakeSortFieldInfo);
		for (const auto &field : sort->fields) {
			estimate += EstimateStringMemory(field.expression);
			estimate += EstimateStringMemory(field.dialect);
		}
	}
	return estimate;
}

idx_t EstimateViewEntryMemory(const DuckLakeViewEntry &view) {
	idx_t estimate = sizeof(DuckLakeViewEntry);
	estimate += view.GetViewUUID().size();
	estimate += view.GetQuerySQL().size();

	estimate += EstimateTagMemory(view.comment, view.tags);
	estimate += view.aliases.size() * sizeof(string);
	for (const auto &alias : view.aliases) {
		estimate += EstimateStringMemory(alias.GetIdentifierName());
	}
	if (view.HasColumnComments()) {
		// the info of the base class does not parse the query
		auto info = view.ViewCatalogEntry::GetInfo();
		for (const auto &comment : info->Cast<CreateViewInfo>().column_comments_map) {
			estimate += EstimateStringMemory(comment.first.GetIdentifierName()) + MAP_NODE_OVERHEAD;
			estimate += sizeof(Value) + EstimateValueMemory(comment.second);
		}
	}
	return estimate;
}

idx_t EstimateMacroEntryMemory(const MacroCatalogEntry &macro_entry) {
	idx_t estimate = EstimateTagMemory(macro_entry.comment, macro_entry.tags);
	estimate += macro_entry.macros.size() * sizeof(MacroFunction);
	for (const auto &macro : macro_entry.macros) {
		estimate += macro->ToSQL().size();
		estimate += macro->parameters.size() * sizeof(ParsedExpression);
		estimate += macro->types.size() * sizeof(LogicalType);
	}
	return estimate;
}

idx_t EstimateCatalogEntryMemory(const CatalogEntry &entry) {
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		return EstimateTableEntryMemory(entry.Cast<DuckLakeTableEntry>());
	case CatalogType::VIEW_ENTRY:
		return EstimateViewEntryMemory(entry.Cast<DuckLakeViewEntry>());
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return EstimateMacroEntryMemory(entry.Cast<MacroCatalogEntry>());
	default:
		return EstimateTagMemory(entry.comment, entry.tags);
	}
}

idx_t EstimateSchemaMemory(DuckLakeSchemaEntry &schema) {
	idx_t estimate = 0;
	schema.ScanSchemaTree([&](SchemaCatalogEntry &current) {
		estimate += EstimateCatalogEntryMemory(current);
		auto &current_schema = current.Cast<DuckLakeSchemaEntry>();
		for (auto &table : current_schema.GetTablePositions()) {
			estimate += EstimateStringMemory(table.first) + sizeof(idx_t) + MAP_NODE_OVERHEAD;
		}
		for (auto type : {CatalogType::TABLE_ENTRY, CatalogType::MACRO_ENTRY, CatalogType::TABLE_MACRO_ENTRY}) {
			for (auto &entry : current_schema.GetCatalogSet(type).GetEntries()) {
				estimate += EstimateCatalogEntryMemory(*entry.second);
			}
		}
	});
	return estimate;
}

idx_t EstimateCatalogSetMemory(const DuckLakeCatalogSet &catalog_set) {
	idx_t estimate = sizeof(DuckLakeCatalogSet);
	estimate += catalog_set.GetEntries().size() * (sizeof(string) + sizeof(unique_ptr<CatalogEntry>));
	estimate += catalog_set.TotalEntryCount() * (sizeof(idx_t) + sizeof(reference<CatalogEntry>));
	for (auto &entry : catalog_set.GetEntries()) {
		auto &catalog_entry = *entry.second;
		if (catalog_entry.type != CatalogType::SCHEMA_ENTRY) {
			// LCOV_EXCL_START
			estimate += EstimateCatalogEntryMemory(catalog_entry);
			continue;
			// LCOV_EXCL_STOP
		}
		estimate += EstimateSchemaMemory(catalog_entry.Cast<DuckLakeSchemaEntry>());
	}
	return estimate;
}

} // namespace

optional_idx DuckLakeTableStatsCacheEntry::GetEstimatedCacheMemory() const {
	idx_t estimate = sizeof(DuckLakeTableStats);
	estimate += stats.column_stats.size() * ESTIMATED_BYTES_PER_COLUMN_STATS;
	return estimate;
}

bool DuckLakeTableStatsCacheEntry::HoldAt(const DuckLakeSnapshot &snapshot, bool in_commit) const {
	if (schema_version != snapshot.schema_version) {
		return false;
	}
	if (snapshot_id == snapshot.snapshot_id) {
		return true;
	}
	if (in_commit) {
		// a commit adds to the row count, which another one that only drops files lowers without a new file id
		return false;
	}
	if (!in_block) {
		return true;
	}
	// rows of an older snapshot can lie outside of bounds that a commit narrowed, and stats that were loaded behind a
	// later commit lack the column stats that the snapshot of that commit has
	return snapshot_id < snapshot.snapshot_id && (!has_stats || !stats.column_stats.empty());
}

optional_idx DuckLakeTableRecordCountCacheEntry::GetEstimatedCacheMemory() const {
	return sizeof(DuckLakeTableRecordCountCacheEntry) + record_counts.size() * ESTIMATED_BYTES_PER_TABLE;
}

DuckLakeSchemaCacheEntry::DuckLakeSchemaCacheEntry(unique_ptr<DuckLakeCatalogSet> catalog_set_p,
                                                   idx_t catalog_version_p)
    : catalog_set(std::move(*catalog_set_p)), catalog_version(catalog_version_p),
      estimated_memory(EstimateCatalogSetMemory(catalog_set)) {
}

optional_idx DuckLakeSchemaCacheEntry::GetEstimatedCacheMemory() const {
	auto table_blocks = catalog_set.GetTableBlocks();
	return estimated_memory + (table_blocks ? table_blocks->GetMemory() : 0);
}

void DuckLakeSchemaPinState::Clear() {
	lock_guard<mutex> guard(lock);
	pins.clear();
	query_entries.clear();
}

void DuckLakeSchemaPinState::SetQuery(transaction_t query) {
	if (entries_query != query) {
		entries_query = query;
		query_entries.clear();
	}
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeSchemaPinState::GetQueryEntry(transaction_t query, idx_t schema_version) {
	lock_guard<mutex> guard(lock);
	SetQuery(query);
	auto entry = query_entries.find(schema_version);
	return entry == query_entries.end() ? nullptr : entry->second;
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeSchemaPinState::Pin(transaction_t query, idx_t schema_version,
                                                                 shared_ptr<DuckLakeSchemaCacheEntry> entry) {
	D_ASSERT(entry);
	lock_guard<mutex> guard(lock);
	SetQuery(query);
	auto *raw = entry.get();
	pins.emplace(raw, entry);
	return query_entries.emplace(schema_version, std::move(entry)).first->second;
}

void DuckLakeCatalog::EnsureCommitInfoProvided(const DuckLakeSnapshotCommit &commit_info) const {
	DuckLakeTransactionState::EnsureCommitInfoProvided(IsCommitInfoRequired(), commit_info);
}

DuckLakeCatalog::DuckLakeCatalog(AttachedDatabase &db_p, DuckLakeOptions options_p)
    : Catalog(db_p), options(std::move(options_p)), last_uncommitted_catalog_version(TRANSACTION_ID_START),
      instance_id(UUID::ToString(UUID::GenerateRandomUUID())) {
	// figure out the metadata server type
	auto entry = options.metadata_parameters.find("type");
	if (entry != options.metadata_parameters.end()) {
		// metadata type is explicitly provided - fetch it
		metadata_type = entry->second.ToString();
	} else {
		// extract from the connection string
		string path = options.metadata_path;
		DBPathAndType::ExtractExtensionPrefix(path, metadata_type);
	}
}

const DuckLakeMetadataProfile &DuckLakeCatalog::MetadataProfile() const {
	return metadata_profile ? *metadata_profile : DuckLakeMetadataProfile::Default();
}

void DuckLakeCatalog::SetMetadataProfile(shared_ptr<const DuckLakeMetadataProfile> profile) {
	metadata_profile = std::move(profile);
}

DuckLakeCatalog::~DuckLakeCatalog() {
	// a transaction can still cache entries after DETACH, and a rolled back ATTACH never detaches
	EvictCacheEntries();
	UnregisterCatalog();
}

void DuckLakeCatalog::ConnectREST() {
	auto url = MetadataPath();
	if (StringUtil::StartsWith(url, "rest:")) {
		url = url.substr(5);
	}
	string token;
	auto entry = options.metadata_parameters.find("token");
	if (entry != options.metadata_parameters.end()) {
		token = entry->second.ToString();
	}
	string catalog_name;
	entry = options.metadata_parameters.find("catalog");
	if (entry != options.metadata_parameters.end()) {
		catalog_name = entry->second.ToString();
	}
	// the branch that the client names to the server, none for main
	auto branch_name = StringUtil::CIEquals(options.branch_name, "main") ? string() : options.branch_name;
	auto client = make_uniq<DuckLakeRESTClient>(GetDatabase(), std::move(url), std::move(token));
	// the server tells the client the prefix of the catalog, and which requests it supports
	client->Discover(catalog_name, branch_name);
	rest_client = std::move(client);
}

DuckLakeRESTClient &DuckLakeCatalog::GetRESTClient() {
	if (!rest_client) {
		// LCOV_EXCL_START
		throw InternalException("The REST catalog is not connected to its server");
		// LCOV_EXCL_STOP
	}
	return *rest_client;
}

void DuckLakeCatalog::FinalizeLoad(optional_ptr<ClientContext> context) {
	// initialize the metadata database
	unique_ptr<Connection> con;
	if (!context) {
		// only reached when a lake opens as the main database, see pdet/ducklake_internal#115
		// LCOV_EXCL_START
		con = make_uniq<Connection>(GetDatabase());
		con->BeginTransaction();
		context = con->context.get();
		// LCOV_EXCL_STOP
	}
	if (options.config_options.find("write_deletion_vectors") == options.config_options.end()) {
		bool write_deletion_vectors = false;
		if (context->TryGetCurrentSetting("ducklake_write_deletion_vectors", write_deletion_vectors)) {
			options.config_options["write_deletion_vectors"] = write_deletion_vectors ? "true" : "false";
		}
	}
	RegisterCatalog(*context, VerifySwitchBranch(*context));
	DuckLakeInitializer initializer(*context, *this, options);
	try {
		initializer.Initialize();
		// another connection can detach or replace the metadata database during the load
		VerifySwitchBranch(*context);
	} catch (...) {
		// a database that failed to attach does not keep its name in the calling transaction
		auto &meta_transaction = MetaTransaction::Get(*context);
		if (meta_transaction.GetReferencedDatabase(GetAttached().GetName()).get() == &GetAttached()) {
			meta_transaction.DetachDatabase(GetAttached());
		}
		throw;
	}
	db.tags["data_path"] = DataPath();
	if (con) {
		// only reached when a lake opens as the main database, see pdet/ducklake_internal#115
		// LCOV_EXCL_START
		con->Commit();
		// LCOV_EXCL_STOP
	}
	initialized = true;
}

static bool CanGeneratePathFromName(const string &name) {
	if (name.size() > DuckLakeUtil::MAX_FILE_NAME_LENGTH) {
		return false;
	}
	for (auto c : name) {
		if (StringUtil::CharacterIsAlphaNumeric(c)) {
			continue;
		}
		if (c == '_' || c == '-') {
			continue;
		}
		return false;
	}
	return true;
}

string DuckLakeCatalog::PathSeparator(const string &path) const {
	return DuckLakeUtil::IsURL(path) ? "/" : separator;
}

string DuckLakeCatalog::GeneratePathFromName(const string &parent_path, const string &uuid, const string &name) {
	// if the name has special characters or is too long we fall back to the uuid
	return parent_path + (CanGeneratePathFromName(name) ? name : uuid) + PathSeparator(parent_path);
}

optional_ptr<CatalogEntry> DuckLakeCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	return CreateSchemaExtended(transaction, info, string(), string());
}

optional_ptr<CatalogEntry> DuckLakeCatalog::CreateSchemaExtended(CatalogTransaction transaction, CreateSchemaInfo &info,
                                                                 string schema_uuid, string schema_data_path) {
	auto &schema_name = info.SchemaName();
	optional_ptr<DuckLakeSchemaEntry> parent;
	if (info.IsNested()) {
		if (!SupportsV1_1Metadata()) {
			throw InvalidInputException("DuckLake 1.0 does not support nested schemas");
		}
		parent = &GetSchema(transaction, info.ParentSchemas(), OnEntryNotFound::THROW_EXCEPTION)
		              ->Cast<DuckLakeSchemaEntry>();
	}
	EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, info.GetQualifiedName().Parent());
	if (LookupSchema(transaction, lookup, OnEntryNotFound::RETURN_NULL)) {
		if (!info.ShouldReplaceOnConflict()) {
			return nullptr;
		}
		DropInfo drop_info;
		drop_info.type = CatalogType::SCHEMA_ENTRY;
		drop_info.SetQualifiedName(lookup.GetQualifiedName());
		DropSchema(transaction.GetContext(), drop_info);
	}
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	//! get a local table-id
	auto schema_id = SchemaIndex(duck_transaction.GetLocalCatalogId());
	if (schema_uuid.empty()) {
		schema_uuid = duck_transaction.GenerateUUID();
	}
	if (schema_data_path.empty()) {
		schema_data_path = parent ? DataPath() + schema_uuid + separator
		                          : GeneratePathFromName(DataPath(), schema_uuid, schema_name.GetIdentifierName());
	} else if (schema_data_path.back() != '/' && schema_data_path.back() != '\\') {
		// the paths of the tables are appended to the path of the schema
		schema_data_path += PathSeparator(schema_data_path);
	}
	auto schema_entry = make_uniq<DuckLakeSchemaEntry>(*this, info, schema_id, std::move(schema_uuid),
	                                                   std::move(schema_data_path), parent);
	auto result = schema_entry.get();
	duck_transaction.CreateEntry(std::move(schema_entry));
	duck_transaction.GetMetadataManager().OnCreateSchema(*result);
	return result;
}

ErrorData DuckLakeCatalog::SupportsCreateTable(BoundCreateTableInfo &info) {
	return ErrorData();
}

void DuckLakeCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, info.GetQualifiedName());
	auto transaction = GetCatalogTransaction(context);
	auto schema = LookupSchema(transaction, schema_lookup, info.if_not_found);
	if (!schema) {
		return;
	}
	auto &ducklake_schema = schema->Cast<DuckLakeSchemaEntry>();
	ducklake_schema.TryDropSchema(transaction, info.cascade);
	transaction.transaction->Cast<DuckLakeTransaction>().DropEntry(context, *schema);
}

void DuckLakeCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	if (!initialized) {
		// only reached when a lake opens as the main database, see pdet/ducklake_internal#115
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	auto transaction = GetCatalogTransaction(context);
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	auto set = duck_transaction.GetTransactionLocalSchemas();
	if (set) {
		for (auto &entry : set->GetEntries()) {
			auto &schema_entry = entry.second->Cast<DuckLakeSchemaEntry>();
			if (schema_entry.ParentDuckLakeSchema()) {
				continue;
			}
			schema_entry.ScanSchemaTree(transaction, callback);
		}
	}
	auto snapshot = duck_transaction.GetSnapshot();
	auto &schemas = GetSchemaForSnapshot(duck_transaction, snapshot);
	for (auto &schema : schemas.GetEntries()) {
		auto &schema_entry = schema.second->Cast<DuckLakeSchemaEntry>();
		if (duck_transaction.IsDeleted(schema_entry)) {
			continue;
		}
		schema_entry.ScanSchemaTree(transaction, callback);
	}
}

optional_ptr<CatalogEntry> DuckLakeCatalog::GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
                                                         SchemaIndex schema_id) {
	auto local_entry = transaction.GetLocalEntryById(schema_id);
	if (local_entry) {
		// LCOV_EXCL_START
		return local_entry;
		// LCOV_EXCL_STOP
	}
	auto &schema = GetSchemaForSnapshot(transaction, snapshot);
	return schema.GetEntryById(schema_id);
}

optional_ptr<CatalogEntry> DuckLakeCatalog::GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
                                                         TableIndex table_id) {
	return GetEntryById(transaction, GetSchemaForSnapshot(transaction, snapshot), table_id);
}

optional_ptr<CatalogEntry> DuckLakeCatalog::GetEntryById(DuckLakeTransaction &transaction,
                                                         DuckLakeCatalogSet &catalog_set, TableIndex table_id) {
	auto blocks = catalog_set.GetTableBlocks();
	auto position = blocks ? blocks->FindTable(table_id) : optional_idx();
	if (!position.IsValid()) {
		return catalog_set.GetEntryOutsideBlocks(table_id);
	}
	return LoadTable(transaction, *blocks, position.GetIndex());
}

optional_ptr<CatalogEntry> DuckLakeCatalog::GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
                                                         MacroIndex macro_id) {
	return GetSchemaForSnapshot(transaction, snapshot).GetEntryById(macro_id);
}

string DuckLakeCatalog::GetLoadedTableDataPath(DuckLakeSnapshot snapshot, TableIndex table_id) {
	auto cached = GetObjectCacheInstance().Get<DuckLakeSchemaCacheEntry>(SchemaCacheKey(snapshot.schema_version));
	auto entry = cached ? cached->catalog_set.GetLoadedEntryById(table_id) : nullptr;
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return string();
	}
	return entry->Cast<DuckLakeTableEntry>().DataPath();
}

optional_ptr<DuckLakeTableEntry> DuckLakeCatalog::GetTableAtSchemaVersion(DuckLakeTransaction &transaction,
                                                                          TableIndex table_id, idx_t schema_version,
                                                                          idx_t registrar) {
	if (!OnBranch()) {
		// a table without a version row above the version is the table of the transaction's snapshot
		auto last_change = GetTableSchemaVersions(transaction, table_id).last_change;
		if (last_change.IsValid() && last_change.GetIndex() <= schema_version) {
			auto current = GetEntryById(transaction, transaction.GetSnapshot(), table_id);
			if (current) {
				return &current->Cast<DuckLakeTableEntry>();
			}
		}
	}
	auto snapshot = transaction.GetMetadataManager().GetSnapshotForSchemaVersion(table_id, schema_version, registrar);
	auto entry = GetEntryById(transaction, snapshot, table_id);
	if (!entry) {
		return nullptr;
	}
	return &entry->Cast<DuckLakeTableEntry>();
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeCatalog::GetSchemaCacheEntry(DuckLakeTransaction &transaction,
                                                                          DuckLakeSnapshot snapshot) {
	// a query keeps the set it read first, another connection can drop that set from the cache meanwhile
	auto query_entry = transaction.GetQuerySchemaCacheEntry(snapshot.schema_version);
	if (query_entry) {
		return query_entry;
	}
	auto &cache = GetObjectCacheInstance();
	auto key = SchemaCacheKey(snapshot.schema_version);
	auto cached = cache.Get<DuckLakeSchemaCacheEntry>(key);
	if (!cached) {
		// a caller that misses the version while it loads waits for that load, then looks again before it loads
		SharedLoadGuard shared_load(*this, key);
		cached = cache.Get<DuckLakeSchemaCacheEntry>(key);
		if (!cached) {
			auto catalog_set = LoadSchemaForSnapshot(transaction, snapshot);
			lock_guard<mutex> guard(cache_entries_lock);
			cached = cache.GetOrCreate<DuckLakeSchemaCacheEntry>(key, std::move(catalog_set),
			                                                     GetNewUncommittedCatalogVersion());
			TrackCacheEntry(key, cached);
		}
	}
	return transaction.PinSchemaCacheEntry(snapshot.schema_version, std::move(cached));
}

DuckLakeCatalogSet &DuckLakeCatalog::GetSchemaForSnapshot(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot) {
	return GetSchemaCacheEntry(transaction, snapshot)->catalog_set;
}

idx_t DuckLakeCatalog::GetSchemaCatalogVersion(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot) {
	return GetSchemaCacheEntry(transaction, snapshot)->catalog_version;
}

//! `parent_path` is the quoted path of the enclosing column (e.g. "s"), empty for a top-level column
static unique_ptr<DuckLakeFieldId> TransformColumnType(const DuckLakeColumnInfo &col, const string &parent_path = "") {
	DuckLakeColumnData col_data;
	col_data.id = col.id;
	const auto quoted_name = "\"" + col.name.GetIdentifierName() + "\"";
	const auto path = parent_path.empty() ? quoted_name : parent_path + "." + quoted_name;
	if (col.children.empty()) {
		auto col_type = DuckLakeTypes::FromString(col.type);
		if (DuckLakeTypes::IsNested(col_type)) {
			throw InvalidInputException("Column %s has the nested type \"%s\" but no child columns", path, col.type);
		}
		col_data.initial_default = col.initial_default.DefaultCastAs(col_type);
		if (!col.default_value.IsNull()) {
			if (col.default_value_type == "literal") {
				col_data.default_value = DuckLakeUtil::LiteralDefaultExpression(col.default_value, col_type);
			} else if (col.default_value_type == "expression") {
				col_data.default_value =
				    Parser::GetBuiltinParser().ParseSingleExpression(col.default_value.GetValue<string>());
			} else {
				throw NotImplementedException("Column type %s is not supported", col.default_value_type);
			}
		}
		return make_uniq<DuckLakeFieldId>(std::move(col_data), col.name, std::move(col_type));
	}
	auto type = DuckLakeTypes::FromColumnInfo(col);
	vector<unique_ptr<DuckLakeFieldId>> child_fields;
	for (auto &child_col : col.children) {
		child_fields.push_back(TransformColumnType(child_col, path));
	}
	return make_uniq<DuckLakeFieldId>(std::move(col_data), col.name, std::move(type), std::move(child_fields));
}

static LogicalType ParseMacroParameterType(const string &type) {
	LogicalType result;
	try {
		result = DuckLakeTypes::FromString(type);
	} catch (InvalidInputException &) {
		// nested types are stored as types of the macro dialect
		// catalog lookups would reenter the catalog that is loading
		return DuckLakeTypes::FromDuckDBString(type);
	}
	// older versions stored nested types without their child types, so these parameters are loaded untyped
	return DuckLakeTypes::IsNested(result) ? LogicalType::UNKNOWN : result;
}

//! The type of constants inside list and struct literals, the form in which DuckLake 1.0 wrote some nested values
static bool TryGetNestedLiteralType(ClientContext &context, const ParsedExpression &expr, LogicalType &result) {
	if (expr.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
		result = expr.Cast<ConstantExpression>().GetLiteral().ToValue().type();
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<FunctionExpression>();
	auto &name = function.FunctionName();
	bool is_list = name == "list_value";
	if (function.IsOperator() || (!is_list && name != "struct_pack")) {
		return false;
	}
	LogicalType child_type = LogicalType::SQLNULL;
	child_list_t<LogicalType> child_types;
	for (auto &argument : function.GetArguments()) {
		LogicalType argument_type;
		if (!TryGetNestedLiteralType(context, argument.GetExpression(), argument_type)) {
			return false;
		}
		if (!is_list) {
			child_types.emplace_back(argument.GetName(), argument_type);
		} else if (!LogicalType::TryGetMaxLogicalType(context, child_type, argument_type, child_type)) {
			return false;
		}
	}
	result = is_list ? LogicalType::LIST(child_type) : LogicalType::STRUCT(std::move(child_types));
	return true;
}

//! DuckLake 1.0 stored a nested default as the text of its value, which does not quote most strings
static unique_ptr<ParsedExpression> LegacyNestedDefault(ClientContext &context, const Identifier &macro_name,
                                                        const DuckLakeMacroParameters &param) {
	try {
		auto expr = Parser::GetBuiltinParser().ParseSingleExpression(StringValue::Get(param.default_value));
		LogicalType type;
		Value value;
		if (TryGetNestedLiteralType(context, *expr, type) &&
		    DuckLakeUtil::TryReadTextAs(param.default_value, type, value)) {
			return ConstantExpression::FromValue(value);
		}
	} catch (std::exception &) {
	}
	// the macro stays usable when the parameter is passed
	vector<unique_ptr<ParsedExpression>> children;
	children.push_back(ConstantExpression::FromValue(Value(macro_name)));
	children.push_back(ConstantExpression::FromValue(Value(param.parameter_name)));
	QualifiedName function_name(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA),
	                            Identifier("ducklake_unreadable_macro_default"));
	return make_uniq<FunctionExpression>(function_name, std::move(children));
}

unique_ptr<CreateMacroInfo> CreateMacroInfoFromDucklake(ClientContext &context, DuckLakeMacroInfo &macro,
                                                        const Identifier &schema_name) {
	CatalogType type;
	if (macro.implementations.front().type == "scalar") {
		type = CatalogType::MACRO_ENTRY;
	} else if (macro.implementations.front().type == "table") {
		type = CatalogType::TABLE_MACRO_ENTRY;
	} else {
		throw NotImplementedException("Macro type %s is not implemented", macro.implementations.front().type);
	}
	auto macro_info = make_uniq<CreateMacroInfo>(type);
	macro_info->SetFunctionName(macro.macro_name);
	macro_info->SetSchema(schema_name);
	macro_info->temporary = false;
	macro_info->internal = false;
	for (auto &impl : macro.implementations) {
		unique_ptr<MacroFunction> macro_function;
		if (impl.type == "scalar") {
			macro_function = make_uniq<ScalarMacroFunction>(Parser::GetBuiltinParser().ParseSingleExpression(impl.sql));
		} else if (impl.type == "table") {
			macro_function = make_uniq<TableMacroFunction>(Parser::GetBuiltinParser().ParseSelectNode(impl.sql));
		} else {
			throw InternalException("Unrecognized macro type %s in CreateMacroInfoFromDucklake", impl.type);
		}
		for (auto &param : impl.parameters) {
			macro_function->parameters.push_back(make_uniq<ColumnRefExpression>(param.parameter_name));
			macro_function->types.push_back(ParseMacroParameterType(param.parameter_type));
			if (param.default_value_type == "expression") {
				macro_function->default_parameters.insert(
				    param.parameter_name,
				    Parser::GetBuiltinParser().ParseSingleExpression(param.default_value.GetValue<string>()));
				continue;
			}
			auto expr_type = DuckLakeTypes::FromString(param.default_value_type);
			// a parameter without a default has no default value over REST
			bool null_default = param.default_value.IsNull() || StringValue::Get(param.default_value) == "NULL";
			if (DuckLakeTypes::IsNested(expr_type) && !null_default) {
				macro_function->default_parameters.insert(param.parameter_name,
				                                          LegacyNestedDefault(context, macro.macro_name, param));
				continue;
			}
			if (expr_type.id() != LogicalTypeId::UNKNOWN) {
				Value casted_value;
				// typed NULL defaults are stored as the text NULL
				if (null_default && !DuckLakeTypes::IsStringType(expr_type)) {
					// nested types are stored without their child types
					casted_value = expr_type.IsNested() ? Value() : Value(expr_type);
				} else {
					casted_value = param.default_value.CastAs(context, expr_type);
				}
				auto casted_expr = ConstantExpression::FromValue(casted_value);
				macro_function->default_parameters.insert(param.parameter_name, std::move(casted_expr));
			}
		}
		macro_info->macros.push_back(std::move(macro_function));
	}
	return macro_info;
}

//! Keeps the implementations of DuckDB or installs an error placeholder
static void KeepCallableImplementations(DuckLakeMacroInfo &macro) {
	vector<DuckLakeMacroImplementation> callable;
	set<string> uncallable;
	// scalar for a macro of types that DuckDB does not have, its schema is not empty
	string macro_type;
	DuckLakeMacroImplementation failing;
	identifier_set_t parameter_names;
	for (auto &impl : macro.implementations) {
		bool known_type = impl.type == "scalar" || impl.type == "table";
		if (known_type && macro_type.empty()) {
			macro_type = impl.type;
		}
		if (IsDuckDBDialect(impl.dialect) && known_type) {
			// an entry has one kind, the first implementation that DuckDB can call decides it
			if (callable.empty() || impl.type == callable.front().type) {
				callable.push_back(std::move(impl));
			}
			continue;
		}
		uncallable.insert(known_type ? "one of the dialect " + impl.dialect : "one of the type " + impl.type);
		// the parameters of every overload, each optional
		for (auto &param : impl.parameters) {
			if (!parameter_names.insert(param.parameter_name).second) {
				continue;
			}
			DuckLakeMacroParameters optional_param;
			optional_param.parameter_name = param.parameter_name;
			optional_param.parameter_type = "unknown";
			optional_param.default_value = Value("NULL");
			optional_param.default_value_type = "expression";
			failing.parameters.push_back(std::move(optional_param));
		}
	}
	if (callable.empty()) {
		auto message = StringUtil::Format("Macro %s has no implementation that DuckDB can call, the catalog has %s",
		                                  SQLIdentifier::ToString(macro.macro_name.GetIdentifierName()),
		                                  uncallable.empty() ? "none" : StringUtil::Join(uncallable, ", "));
		failing.dialect = "duckdb";
		// by its full name, a macro of the lake cannot stand in for the function
		failing.sql = StringUtil::Format("\"system\".main.ducklake_uncallable_macro(%s)", SQLString::ToString(message));
		failing.type = "scalar";
		if (macro_type == "table") {
			failing.sql = "SELECT " + failing.sql;
			failing.type = macro_type;
		}
		callable.push_back(std::move(failing));
	}
	macro.implementations = std::move(callable);
}

static void SplitTags(const vector<DuckLakeTag> &tags, Value &comment,
                      InsertionOrderPreservingMap<string> &other_tags) {
	for (auto &tag : tags) {
		if (tag.key == "comment") {
			comment = tag.value;
		} else {
			other_tags[tag.key] = tag.value;
		}
	}
}

static void ApplyTags(const vector<DuckLakeTag> &tags, CreateInfo &info) {
	SplitTags(tags, info.comment, info.tags);
}

static set<SchemaIndex> FindUnreachableSchemas(const vector<DuckLakeSchemaInfo> &schemas) {
	map<SchemaIndex, const DuckLakeSchemaInfo *> schema_by_id;
	for (auto &schema : schemas) {
		schema_by_id[schema.id] = &schema;
	}
	set<SchemaIndex> unreachable;
	set<SchemaIndex> reachable;
	for (auto &schema : schemas) {
		vector<const DuckLakeSchemaInfo *> chain;
		set<SchemaIndex> visited;
		bool chain_is_unreachable = false;
		for (const DuckLakeSchemaInfo *current = &schema; current;) {
			if (reachable.find(current->id) != reachable.end()) {
				break;
			}
			if (unreachable.find(current->id) != unreachable.end()) {
				chain_is_unreachable = true;
				break;
			}
			if (!visited.insert(current->id).second) {
				throw InvalidInputException(
				    "Failed to load DuckLake - schema %s (id %d) has a cyclic parent schema chain", current->name,
				    current->id.index);
			}
			chain.push_back(current);
			if (!current->parent_id.IsValid()) {
				break;
			}
			auto parent_entry = schema_by_id.find(current->parent_id);
			if (parent_entry == schema_by_id.end()) {
				chain_is_unreachable = true;
				break;
			}
			current = parent_entry->second;
		}
		for (auto &entry : chain) {
			if (chain_is_unreachable) {
				unreachable.insert(entry->id);
			} else {
				reachable.insert(entry->id);
			}
		}
	}
	return unreachable;
}

void DuckLakeCatalog::AssignStableOid(CatalogEntry &entry, idx_t id) {
	lock_guard<mutex> guard(entry_oids_lock);
	auto oid = entry_oids.emplace(make_pair(entry.type, id), entry.oid).first->second;
	entry.oid = oid;
}

void DuckLakeCatalog::SetEntryOids(const ducklake_entry_oids_t &oids) {
	lock_guard<mutex> guard(entry_oids_lock);
	entry_oids.insert(oids.begin(), oids.end());
}

unique_ptr<DuckLakeTableEntry> DuckLakeCatalog::CreateTableEntry(DuckLakeSchemaEntry &schema_entry,
                                                                 DuckLakeTableInfo &table) {
	auto create_table_info = make_uniq<CreateTableInfo>(schema_entry, table.name);
	ApplyTags(table.tags, *create_table_info);
	// parse the columns
	auto field_data = make_shared_ptr<DuckLakeFieldData>();
	identifier_set_t not_null_columns;
	create_table_info->columns.Reserve(table.columns.size());
	for (auto &col_info : table.columns) {
		auto field_id = TransformColumnType(col_info);
		if (!col_info.nulls_allowed) {
			not_null_columns.insert(col_info.name);
		}
		ColumnDefinition column(std::move(col_info.name), field_id->Type());
		Value comment;
		InsertionOrderPreservingMap<string> column_tags;
		SplitTags(col_info.tags, comment, column_tags);
		column.SetComment(comment);
		column.SetTags(std::move(column_tags));
		auto default_val = field_id->GetDefault();
		if (default_val) {
			column.SetDefaultValue(std::move(default_val));
		}
		create_table_info->columns.AddColumn(std::move(column));
		field_data->Add(std::move(field_id));
	}
	// create the NOT NULL constraints
	for (auto &not_null_col : not_null_columns) {
		auto &col = create_table_info->columns.GetColumn(not_null_col);
		create_table_info->constraints.push_back(make_uniq<NotNullConstraint>(col.Logical()));
	}
	// a catalog below 2.0 has one lineage, so its entries keep the number a server sent
	auto next_column_id = SupportsBranching() ? optional_idx() : table.next_column_id;
	auto table_entry = make_uniq<DuckLakeTableEntry>(
	    *this, schema_entry, *create_table_info, table.id, std::move(table.uuid), std::move(table.path),
	    std::move(field_data), next_column_id, std::move(table.inlined_data_tables), LocalChangeType::NONE);
	AssignStableOid(*table_entry, table.id.index);
	return table_entry;
}

using find_table_t = std::function<optional_ptr<DuckLakeTableEntry>(TableIndex table_id, const char *entry_kind)>;

//! Sets the partition and sort keys of the tables, find_table returns nullptr for a table without an entry
static void SetTableKeys(const DuckLakeCatalogInfo &catalog, const find_table_t &find_table) {
	for (auto &entry : catalog.partitions) {
		auto table = find_table(entry.table_id, "partition");
		if (!table) {
			continue;
		}
		auto partition = make_uniq<DuckLakePartition>();
		partition->partition_id = entry.id.GetIndex();
		for (auto &field : entry.fields) {
			DuckLakePartitionField partition_field;
			partition_field.partition_key_index = field.partition_key_index;
			partition_field.field_id = field.field_id;
			partition_field.transform = DuckLakePartitionUtils::ParseTransform(field.transform);
			partition->fields.push_back(partition_field);
		}
		table->SetPartitionData(std::move(partition));
	}
	for (auto &entry : catalog.sorts) {
		auto table = find_table(entry.table_id, "sort");
		if (!table) {
			continue;
		}
		auto sort = make_uniq<DuckLakeSort>();
		sort->sort_id = entry.id.GetIndex();
		sort->fields = entry.fields;
		table->SetSortData(std::move(sort));
	}
}

unique_ptr<DuckLakeCatalogSet> DuckLakeCatalog::LoadSchemaForSnapshot(DuckLakeTransaction &transaction,
                                                                      DuckLakeSnapshot snapshot) {
	auto &metadata_manager = transaction.GetMetadataManager();
	// a read that sees later commits misses the tables that another client dropped and expired before it
	optional_idx max_tables;
	if (!metadata_manager.ReadsSeeLaterCommits()) {
		max_tables = DuckLakeTableBlocks::MAX_TABLES_LOADED_AT_ONCE;
	}
	auto catalog = metadata_manager.GetCatalogForSnapshot(snapshot, max_tables);
	// schemas with invisible parents count as dropped
	auto skipped_schemas = FindUnreachableSchemas(catalog.schemas);
	set<TableIndex> skipped_tables;
	map<SchemaIndex, unique_ptr<DuckLakeSchemaEntry>> loaded_schemas;
	map<SchemaIndex, reference<DuckLakeSchemaEntry>> loaded_schema_refs;
	for (auto &schema : catalog.schemas) {
		if (skipped_schemas.find(schema.id) != skipped_schemas.end()) {
			continue;
		}
		CreateSchemaInfo schema_info;
		schema_info.SetSchema(schema.name);
		auto schema_entry = make_uniq<DuckLakeSchemaEntry>(*this, schema_info, schema.id, std::move(schema.uuid),
		                                                   std::move(schema.path));
		AssignStableOid(*schema_entry, schema.id.index);
		loaded_schema_refs.emplace(schema.id, *schema_entry);
		loaded_schemas.emplace(schema.id, std::move(schema_entry));
	}
	ducklake_entries_map_t schema_map;
	for (auto &schema : catalog.schemas) {
		if (skipped_schemas.find(schema.id) != skipped_schemas.end()) {
			continue;
		}
		auto &schema_entry = loaded_schemas[schema.id];
		if (!schema.parent_id.IsValid()) {
			schema_map.insert(make_pair(schema.name.GetIdentifierName(), std::move(schema_entry)));
			continue;
		}
		auto parent = loaded_schema_refs.find(schema.parent_id);
		if (parent == loaded_schema_refs.end()) {
			// LCOV_EXCL_START
			throw InvalidInputException("Failed to load DuckLake - could not find the parent schema of schema %s",
			                            schema.name);
			// LCOV_EXCL_STOP
		}
		schema_entry->SetParentSchema(parent->second.get());
		parent->second.get().AddEntry(CatalogType::SCHEMA_ENTRY, std::move(schema_entry));
	}

	auto schema_set = make_uniq<DuckLakeCatalogSet>(std::move(schema_map));
	auto &schema_id_map = schema_set->GetSchemaIdMap();
	auto find_schema = [&](SchemaIndex schema_id, const char *entry_kind,
	                       const Identifier &entry_name) -> optional_ptr<DuckLakeSchemaEntry> {
		auto entry = schema_id_map.find(schema_id);
		if (entry != schema_id_map.end()) {
			return entry->second.get();
		}
		if (skipped_schemas.find(schema_id) != skipped_schemas.end()) {
			return nullptr;
		}
		throw InvalidInputException(
		    "Failed to load DuckLake - could not find schema that corresponds to the %s entry %s", entry_kind,
		    entry_name);
	};
	// load the table entries
	for (auto &table : catalog.tables) {
		auto schema = find_schema(table.schema_id, "table", table.name);
		if (!schema) {
			skipped_tables.insert(table.id);
			continue;
		}
		schema_set->AddEntry(*schema, table.id, CreateTableEntry(*schema, table));
	}
	if (!catalog.table_names.empty()) {
		auto table_blocks = make_uniq<DuckLakeTableBlocks>(snapshot, catalog.table_row_kinds);
		for (auto &table : catalog.table_names) {
			auto schema = find_schema(table.schema_id, "table", table.name);
			if (schema) {
				schema->AddTable(*table_blocks, table.id, table.name);
			}
		}
		schema_set->SetTableBlocks(std::move(table_blocks));
	}

	// load the view entries
	for (auto &view : catalog.views) {
		auto schema = find_schema(view.schema_id, "view", view.name);
		if (!schema) {
			continue;
		}
		auto &schema_entry = *schema;
		auto create_view_info = make_uniq<CreateViewInfo>(schema_entry, view.name);
		create_view_info->aliases = std::move(view.column_aliases);
		ApplyTags(view.tags, *create_view_info);
		for (auto &ct : view.column_tags) {
			if (ct.key == "comment") {
				create_view_info->column_comments_map[ct.column_name] = ct.value;
			}
		}
		auto view_entry =
		    make_uniq<DuckLakeViewEntry>(*this, schema_entry, *create_view_info, view.id, std::move(view.uuid),
		                                 std::move(view.sql), LocalChangeType::NONE);
		if (!IsDuckDBDialect(view.dialect)) {
			view_entry->SetDialect(std::move(view.dialect));
		}
		AssignStableOid(*view_entry, view.id.index);
		schema_set->AddEntry(schema_entry, view.id, std::move(view_entry));
	}

	// load the macros
	for (auto &macro : catalog.macros) {
		auto schema = find_schema(macro.schema_id, "macro", macro.macro_name);
		if (!schema) {
			continue;
		}
		KeepCallableImplementations(macro);
		auto &schema_entry = *schema;
		// the loaded schema is cached for all connections, so the default values are cast on the metadata connection
		auto create_macro = CreateMacroInfoFromDucklake(*transaction.GetConnection().context, macro, schema_entry.name);
		unique_ptr<CatalogEntry> macro_catalog_entry;
		if (create_macro->type == CatalogType::MACRO_ENTRY) {
			macro_catalog_entry =
			    make_uniq<DuckLakeScalarMacroEntry>(*this, schema_entry, *create_macro, macro.macro_id);
		} else {
			macro_catalog_entry =
			    make_uniq<DuckLakeTableMacroEntry>(*this, schema_entry, *create_macro, macro.macro_id);
		}
		AssignStableOid(*macro_catalog_entry, macro.macro_id.index);
		schema_set->AddEntry(schema_entry, macro.macro_id, std::move(macro_catalog_entry));
	}

	auto find_table = [&](TableIndex table_id, const char *entry_kind) -> optional_ptr<DuckLakeTableEntry> {
		auto table = schema_set->GetEntryOutsideBlocks(table_id);
		if (table && table->type == CatalogType::TABLE_ENTRY) {
			return table->Cast<DuckLakeTableEntry>();
		}
		if (skipped_tables.find(table_id) != skipped_tables.end()) {
			return nullptr;
		}
		throw InvalidInputException("Could not find matching table for %s entry", entry_kind);
	};
	SetTableKeys(catalog, find_table);
	return schema_set;
}

//! The end of the key that a load of the tables of the range runs under
static string TableRangeKey(const DuckLakeTableRange &table_range) {
	return StringUtil::Format(":tables:%llu:%llu", table_range.first.index, table_range.last.index);
}

optional_ptr<CatalogEntry> DuckLakeCatalog::LoadTable(DuckLakeTransaction &transaction, DuckLakeTableBlocks &blocks,
                                                      idx_t position) {
	auto entries = LoadTables(transaction, blocks, {position}, true);
	return entries.empty() ? nullptr : &entries[0].get();
}

vector<reference<DuckLakeTableEntry>> DuckLakeCatalog::LoadTables(DuckLakeTransaction &transaction,
                                                                  DuckLakeTableBlocks &blocks,
                                                                  const vector<idx_t> &positions, bool is_lookup) {
	DuckLakeTableBlocks::BlockRange missing;
	auto view = transaction.GetMetadataView();
	if (blocks.FindMissingBlocks(positions, view, 0, missing)) {
		// a transaction beside this one may have loaded them
		view = transaction.ReadMetadataView();
	}
	auto further_blocks = [&]() {
		return blocks.GetFurtherBlocks(transaction.GetBlockLoads(blocks.GetSnapshot().schema_version), is_lookup);
	};
	while (blocks.FindMissingBlocks(positions, view, further_blocks(), missing)) {
		LoadTableBlocks(transaction, blocks, missing);
	}
	return blocks.GetEntries(positions, view);
}

void DuckLakeCatalog::LoadTableBlocks(DuckLakeTransaction &transaction, DuckLakeTableBlocks &blocks,
                                      const DuckLakeTableBlocks::BlockRange &block_range) {
	auto &metadata_manager = transaction.GetMetadataManager();
	auto view = transaction.ReadMetadataView();
	auto schema_version = blocks.GetSnapshot().schema_version;
	auto table_range = blocks.GetTableRange(block_range);
	auto cache_key = SchemaCacheKey(schema_version);
	// a caller that misses the blocks while they load waits for that load, then looks again before it loads
	SharedLoadGuard shared_load(*this, cache_key + TableRangeKey(table_range));
	if (blocks.IsLoaded(block_range, view)) {
		return;
	}
	transaction.CountBlockLoad(schema_version);
	auto catalog = metadata_manager.GetTablesForSnapshot(blocks.GetSnapshot(), table_range,
	                                                     blocks.GetSchemaPaths(block_range), blocks.GetRowKinds());
	// a table without an entry has expired or belongs to a skipped schema
	map<TableIndex, DuckLakeTableBlocks::LoadedTable> loaded_tables;
	for (auto table_id : blocks.GetTableIds(block_range)) {
		loaded_tables.emplace(table_id, DuckLakeTableBlocks::LoadedTable());
	}
	for (auto &table : catalog.tables) {
		auto &entry = loaded_tables[table.id].entry;
		auto position = blocks.FindTable(table.id);
		if (position.IsValid()) {
			entry = CreateTableEntry(blocks.GetSchema(position.GetIndex()), table);
		}
	}
	SetTableKeys(catalog, [&](TableIndex table_id, const char *entry_kind) -> optional_ptr<DuckLakeTableEntry> {
		auto table = loaded_tables.find(table_id);
		if (table == loaded_tables.end()) {
			throw InvalidInputException("Could not find matching table for %s entry", entry_kind);
		}
		return table->second.entry.get();
	});
	for (auto &table : loaded_tables) {
		if (table.second.entry) {
			table.second.estimated_memory = EstimateTableEntryMemory(*table.second.entry);
		}
	}
	// an expiry keeps the rows that a snapshot still sees, and all snapshots of a schema version see the same ones
	auto found_all_rows = view.newest_schema_version.GetIndex() == schema_version ||
	                      metadata_manager.HasSnapshotAtSchemaVersion(schema_version);
	blocks.AddLoad(block_range, view, ++ended_table_loads, found_all_rows, std::move(loaded_tables));

	// the object cache reads the memory of an entry when it is put there
	auto &cache = GetObjectCacheInstance();
	lock_guard<mutex> guard(cache_entries_lock);
	auto cached = cache.Get<DuckLakeSchemaCacheEntry>(cache_key);
	if (cached && cached->catalog_set.GetTableBlocks().get() == &blocks) {
		cache.Put(std::move(cache_key), std::move(cached));
	}
}

set<idx_t> DuckLakeCatalog::GetLoadedNameMapIds() {
	lock_guard<mutex> guard(name_maps_lock);
	set<idx_t> result;
	for (auto &entry : name_maps.name_maps) {
		result.insert(entry.first.index);
	}
	return result;
}

void DuckLakeCatalog::AddNameMaps(vector<DuckLakeColumnMappingInfo> column_mappings) {
	lock_guard<mutex> guard(name_maps_lock);
	AddNameMapsInternal(std::move(column_mappings));
}

void DuckLakeCatalog::AddNameMapsInternal(vector<DuckLakeColumnMappingInfo> column_mappings) {
	for (auto &column_mapping : column_mappings) {
		if (name_maps.name_maps.find(column_mapping.mapping_id) == name_maps.name_maps.end()) {
			name_maps.Add(DuckLakeNameMap::FromColumnMapping(std::move(column_mapping)));
		}
	}
}

void DuckLakeCatalog::LoadNameMaps(DuckLakeTransaction &transaction) {
	auto snapshot = transaction.GetSnapshot();
	optional_idx start_from;
	{
		lock_guard<mutex> guard(name_maps_lock);
		if (loaded_name_map_index.IsValid() && snapshot.next_file_id <= loaded_name_map_index.GetIndex()) {
			// we have already loaded all name maps that could be relevant for this snapshot
			return;
		}
		start_from = loaded_name_map_index;
	}
	// The query runs without name_maps_lock: on a remote catalog it reads its blocks through the async pool, whose
	// threads open files and wait for the lock in TryGetMappingById, so a query under the lock could never finish.
	auto new_name_maps = transaction.GetMetadataManager().GetColumnMappings(start_from);
	lock_guard<mutex> guard(name_maps_lock);
	// a load also reads maps at or above the next file id of its snapshot, the next load fetches them again
	AddNameMapsInternal(std::move(new_name_maps));
	if (!loaded_name_map_index.IsValid() || snapshot.next_file_id > loaded_name_map_index.GetIndex()) {
		loaded_name_map_index = snapshot.next_file_id;
	}
}

shared_ptr<const DuckLakeNameMap> DuckLakeCatalog::TryGetMappingById(DuckLakeTransaction &transaction,
                                                                     MappingIndex mapping_id) {
	{
		lock_guard<mutex> guard(name_maps_lock);
		auto entry = name_maps.name_maps.find(mapping_id);
		if (entry != name_maps.name_maps.end()) {
			return entry->second;
		}
	}
	LoadNameMaps(transaction);
	// try to fetch the name map again
	lock_guard<mutex> guard(name_maps_lock);
	auto entry = name_maps.name_maps.find(mapping_id);
	if (entry != name_maps.name_maps.end()) {
		return entry->second;
	}
	// still no success - return nullptr
	return nullptr;
}

MappingIndex DuckLakeCatalog::TryGetCompatibleNameMap(DuckLakeTransaction &transaction,
                                                      const DuckLakeNameMap &name_map) {
	LoadNameMaps(transaction);
	lock_guard<mutex> guard(name_maps_lock);
	return name_maps.TryGetCompatibleNameMap(name_map);
}

unique_ptr<DuckLakeTableStats> DuckLakeCatalog::ConstructTableStats(optional_ptr<CatalogEntry> table_entry,
                                                                    const DuckLakeGlobalStatsInfo &global_stats) {
	if (!table_entry) {
		// failed to find the referenced table entry - this means the table does not exist for this snapshot
		// since the global stats are not versioned this is not an error
		return nullptr;
	}
	auto &table = table_entry->Cast<DuckLakeTableEntry>();
	return DuckLakeTableStats::FromGlobalStats(global_stats,
	                                           [&](FieldIndex field_index) -> optional_ptr<const LogicalType> {
		                                           auto field = table.GetFieldId(field_index);
		                                           return field ? &field->Type() : nullptr;
	                                           });
}

shared_ptr<DuckLakeTableStats> DuckLakeCatalog::GetTableStats(DuckLakeTransaction &transaction, TableIndex table_id) {
	return GetTableStats(transaction, transaction.GetSnapshot(), table_id);
}

shared_ptr<DuckLakeTableStats> DuckLakeCatalog::GetTableStats(DuckLakeTransaction &transaction,
                                                              DuckLakeSnapshot snapshot, TableIndex table_id,
                                                              optional_ptr<DuckLakeCommitStats> commit_stats) {
	auto &cache = GetObjectCacheInstance();
	auto key = StatsCacheKey(snapshot.next_file_id, table_id);
	auto cached = cache.Get<DuckLakeTableStatsCacheEntry>(key);
	if (commit_stats && !(cached && cached->HoldAt(snapshot, true))) {
		cached = commit_stats->entries[table_id];
	}
	if (cached && cached->HoldAt(snapshot, commit_stats != nullptr)) {
		if (!cached->has_stats) {
			// cached negative result
			return nullptr;
		}
		auto *raw = cached.get();
		return shared_ptr<DuckLakeTableStats>(std::move(cached), &raw->stats);
	}

	auto schema_entry = GetSchemaCacheEntry(transaction, snapshot);
	auto &catalog_set = schema_entry->catalog_set;
	if (!GetEntryById(transaction, catalog_set, table_id)) {
		// a table that is not part of the snapshot, e.g. one created in this transaction, has no stats in it
		return nullptr;
	}
	shared_ptr<DuckLakeTableStatsCacheEntry> requested_entry;
	if (commit_stats) {
		requested_entry = LoadTableStats(transaction, snapshot, table_id, catalog_set, commit_stats);
	} else {
		auto load_key = StatsLoadKey(snapshot);
		auto blocks = catalog_set.GetTableBlocks();
		if (blocks) {
			auto view = transaction.GetMetadataView();
			load_key += TableRangeKey(blocks->GetTableRange(blocks->GetLoadedBlocks(table_id, view)));
		}
		// a caller that misses the stats of the snapshot while they load waits for that load, then looks again
		SharedLoadGuard shared_load(*this, std::move(load_key));
		requested_entry = cache.Get<DuckLakeTableStatsCacheEntry>(key);
		if (!requested_entry || !requested_entry->HoldAt(snapshot, false)) {
			requested_entry = LoadTableStats(transaction, snapshot, table_id, catalog_set, nullptr);
		}
	}
	if (!requested_entry || !requested_entry->has_stats) {
		return nullptr;
	}
	auto *raw = requested_entry.get();
	return shared_ptr<DuckLakeTableStats>(std::move(requested_entry), &raw->stats);
}

shared_ptr<DuckLakeTableStatsCacheEntry>
DuckLakeCatalog::LoadTableStats(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot, TableIndex table_id,
                                DuckLakeCatalogSet &catalog_set, optional_ptr<DuckLakeCommitStats> commit_stats) {
	auto &metadata_manager = transaction.GetMetadataManager();
	auto blocks = catalog_set.GetTableBlocks();
	// one query for the whole snapshot, for the given tables or for the tables that were loaded together with the
	// table, tables without stats are cached as well
	vector<TableIndex> cache_tables;
	vector<DuckLakeGlobalStatsInfo> global_stats;
	if (commit_stats) {
		unordered_set<idx_t> seen;
		cache_tables.push_back(table_id);
		seen.insert(table_id.index);
		for (auto &commit_table : commit_stats->tables) {
			if (catalog_set.HasTable(commit_table) && seen.insert(commit_table.index).second) {
				cache_tables.push_back(commit_table);
			}
		}
		global_stats = blocks ? metadata_manager.GetBlockTableStats(snapshot, cache_tables)
		                      : metadata_manager.GetGlobalTableStats(snapshot, cache_tables);
	} else if (blocks) {
		auto loaded_blocks = blocks->GetLoadedBlocks(table_id, transaction.GetMetadataView());
		cache_tables = blocks->GetTableIds(loaded_blocks);
		global_stats = metadata_manager.GetBlockTableStats(snapshot, blocks->GetTableRange(loaded_blocks));
	} else {
		for (auto &table_entry : catalog_set.GetEntriesOutsideBlocks()) {
			cache_tables.push_back(table_entry.first);
		}
		global_stats = metadata_manager.GetGlobalTableStats(snapshot);
	}
	map<TableIndex, unique_ptr<DuckLakeTableStats>> table_stats;
	for (auto &stats : global_stats) {
		auto table_entry = GetEntryById(transaction, catalog_set, stats.table_id);
		table_stats[stats.table_id] = ConstructTableStats(table_entry, stats);
	}

	auto &cache = GetObjectCacheInstance();
	const bool in_block = blocks != nullptr;
	shared_ptr<DuckLakeTableStatsCacheEntry> requested_entry;
	vector<pair<TableIndex, shared_ptr<ObjectCacheEntry>>> cache_entries_to_put;
	cache_entries_to_put.reserve(cache_tables.size());
	for (auto &current_id : cache_tables) {
		shared_ptr<DuckLakeTableStatsCacheEntry> entry;
		auto stats_entry = table_stats.find(current_id);
		if (stats_entry == table_stats.end() || !stats_entry->second) {
			// cache negative result to avoid repeated metadata queries on empty tables
			entry = make_shared_ptr<DuckLakeTableStatsCacheEntry>(snapshot, in_block);
		} else {
			entry = make_shared_ptr<DuckLakeTableStatsCacheEntry>(snapshot, in_block, std::move(*stats_entry->second));
		}
		if (current_id == table_id) {
			requested_entry = entry;
		}
		if (commit_stats) {
			commit_stats->entries[current_id] = entry;
			// another transaction can read the stats of an older snapshot from an entry that is there
			auto cached = cache.Get<DuckLakeTableStatsCacheEntry>(StatsCacheKey(snapshot.next_file_id, current_id));
			if (cached && cached->schema_version == snapshot.schema_version) {
				continue;
			}
		}
		cache_entries_to_put.emplace_back(current_id, std::move(entry));
	}
	PutStatsCacheEntries(snapshot.next_file_id, std::move(cache_entries_to_put));
	return requested_entry;
}

optional_idx DuckLakeCatalog::GetTableNetRowCount(DuckLakeTransaction &transaction, DuckLakeTableEntry &table) {
	auto snapshot = transaction.GetSnapshot();
	auto key = NetRowCountCacheKey(table.GetTableId());
	auto cached = GetObjectCacheInstance().Get<DuckLakeTableNetRowCountCacheEntry>(key);
	if (cached && cached->snapshot_id == snapshot.snapshot_id) {
		return cached->row_count;
	}
	auto row_count = transaction.GetMetadataManager().GetNetRowCount(table, snapshot);
	if (!row_count.IsValid()) {
		return optional_idx();
	}
	PutCacheEntry(std::move(key),
	              make_shared_ptr<DuckLakeTableNetRowCountCacheEntry>(snapshot.snapshot_id, row_count.GetIndex()));
	return row_count;
}

idx_t DuckLakeCatalog::GetTableRecordCount(DuckLakeTransaction &transaction, TableIndex table_id) {
	auto snapshot = transaction.GetSnapshot();
	auto &cache = GetObjectCacheInstance();
	auto key = RecordCountCacheKey(snapshot.snapshot_id);
	auto cached = cache.Get<DuckLakeTableRecordCountCacheEntry>(key);
	if (!cached) {
		auto record_counts = transaction.GetMetadataManager().GetTableRecordCounts(snapshot);
		cached = make_shared_ptr<DuckLakeTableRecordCountCacheEntry>(std::move(record_counts));
		PutCacheEntry(std::move(key), cached);
	}
	auto entry = cached->record_counts.find(table_id);
	return entry == cached->record_counts.end() ? 0 : entry->second;
}

optional_ptr<SchemaCatalogEntry> DuckLakeCatalog::LookupSchema(CatalogTransaction transaction,
                                                               const EntryLookupInfo &schema_lookup,
                                                               OnEntryNotFound if_not_found) {
	if (!initialized) {
		// only reached when a lake opens as the main database, see pdet/ducklake_internal#115
		// LCOV_EXCL_START
		if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw BinderException("Failed to look-up \"%s\" - DuckLake %s is not yet initialized",
			                      schema_lookup.GetEntryName(), GetName());
		}
		return nullptr;
		// LCOV_EXCL_STOP
	}
	auto at_clause = schema_lookup.GetAtClause();
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	return LookupSchemaPath(transaction, schema_lookup, if_not_found, [&](const EntryLookupInfo &lookup) {
		optional_ptr<CatalogEntry> entry;
		if (!at_clause) {
			entry = duck_transaction.GetTransactionLocalSchema(nullptr, lookup.GetEntryIdentifier());
		}
		if (!entry) {
			auto snapshot = duck_transaction.GetSnapshot(at_clause, SnapshotBound::TIME_TRAVEL, transaction.context);
			auto &schemas = GetSchemaForSnapshot(duck_transaction, snapshot);
			entry = schemas.GetEntry(lookup.GetEntryName());
			if (entry && !at_clause && duck_transaction.IsDeleted(*entry)) {
				entry = nullptr;
			}
		}
		return entry;
	});
}

void DuckLakeCatalog::SetEncryption(DuckLakeEncryption new_encryption) {
	if (options.encryption == new_encryption) {
		// already set to this value
		return;
	}
	switch (options.encryption) {
	case DuckLakeEncryption::AUTOMATIC:
		// adopt whichever value here
		options.encryption = new_encryption;
		break;
	case DuckLakeEncryption::ENCRYPTED:
		throw InvalidInputException(
		    "Failed to set encryption - the database is not encrypted but we requested an encrypted database");
	case DuckLakeEncryption::UNENCRYPTED:
		throw InvalidInputException(
		    "Failed to set encryption - the database is encrypted but we requested an unencrypted database");
	default:
		throw InternalException("Unsupported encryption type");
	}
}

unique_ptr<LogicalOperator> DuckLakeCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                             TableCatalogEntry &table,
                                                             unique_ptr<LogicalOperator> plan) {
	throw NotImplementedException("DuckLake does not support indexes");
}

DatabaseSize DuckLakeCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize database_size;
	auto &transaction = DuckLakeTransaction::Get(context, *this);
	auto &metadata_manager = transaction.GetMetadataManager();
	auto table_sizes = metadata_manager.GetTableSizes(transaction.GetSnapshot());
	transaction.VerifyAttachedBranchRow();
	for (auto &table_size : table_sizes) {
		database_size.bytes += table_size.file_size_bytes;
		database_size.bytes += table_size.delete_file_size_bytes;
	}
	return database_size;
}

bool DuckLakeCatalog::InMemory() {
	return false;
}

string DuckLakeCatalog::GetDBPath() {
	return options.metadata_path;
}

bool DuckLakeCatalog::HasConflictingAttachOptions(const string &path, const AttachOptions &attach_options) {
	if (Catalog::HasConflictingAttachOptions(path, attach_options) || OnBranch()) {
		return true;
	}
	// a statement that names a branch resolves the name again
	if (DuckLakeUtil::FindAttachOption(attach_options.options, "branch")) {
		return true;
	}
	return false;
}

optional_ptr<BoundAtClause> DuckLakeCatalog::CatalogSnapshot() const {
	return options.at_clause.get();
}

void DuckLakeCatalog::OnDetach(ClientContext &context) {
	EvictCacheEntries();
	// the metadata database stays attached while another DuckLake uses it
	if (!UnregisterCatalog() || !OwnsMetadataDatabase()) {
		return;
	}
	auto &db_manager = DatabaseManager::Get(context);
	db_manager.DetachDatabase(context, MetadataDatabaseName(), OnEntryNotFound::RETURN_NULL);
}

optional_idx DuckLakeCatalog::GetCatalogVersion(ClientContext &context) {
	return DuckLakeTransaction::Get(context, *this).GetCatalogVersion();
}

static option_map_t &GetOptionScope(DuckLakeOptions &options, const DuckLakeConfigOption &option) {
	if (option.table_id.IsValid()) {
		return options.table_options[option.table_id];
	}
	if (option.schema_id.IsValid()) {
		return options.schema_options[option.schema_id];
	}
	return options.config_options;
}

static DuckLakeConfigOptionUndo GetConfigOptionUndo(const option_map_t &scope, const DuckLakeConfigOption &option) {
	DuckLakeConfigOptionUndo undo;
	undo.option = option;
	auto entry = scope.find(option.option.key);
	undo.was_set = entry != scope.end();
	if (undo.was_set) {
		undo.previous_value = entry->second;
	}
	return undo;
}

DuckLakeConfigOptionUndo DuckLakeCatalog::SetConfigOption(const DuckLakeConfigOption &option) {
	lock_guard<mutex> guard(config_lock);
	auto &scope = GetOptionScope(options, option);
	auto undo = GetConfigOptionUndo(scope, option);
	scope[option.option.key] = option.option.value;
	return undo;
}

DuckLakeConfigOptionUndo DuckLakeCatalog::ResetConfigOption(const DuckLakeConfigOption &option) {
	lock_guard<mutex> guard(config_lock);
	auto &scope = GetOptionScope(options, option);
	auto undo = GetConfigOptionUndo(scope, option);
	undo.reset = true;
	scope.erase(option.option.key);
	return undo;
}

void DuckLakeCatalog::UndoConfigOption(const DuckLakeConfigOptionUndo &undo) {
	lock_guard<mutex> guard(config_lock);
	auto &scope = GetOptionScope(options, undo.option);
	auto entry = scope.find(undo.option.option.key);
	if (undo.reset) {
		if (entry == scope.end() && undo.was_set) {
			scope[undo.option.option.key] = undo.previous_value;
		}
		return;
	}
	if (entry == scope.end() || entry->second != undo.option.option.value) {
		// another transaction has set the option since - leave its value in place
		return;
	}
	if (undo.was_set) {
		entry->second = undo.previous_value;
	} else {
		scope.erase(entry);
	}
}

template <class SCOPE_MAP, class SCOPE_ID>
static bool TryGetOptionInScope(const SCOPE_MAP &scope_map, SCOPE_ID scope_id, const string &option, string &result) {
	if (!scope_id.IsValid()) {
		return false;
	}
	auto scope_entry = scope_map.find(scope_id);
	if (scope_entry == scope_map.end()) {
		return false;
	}
	auto option_entry = scope_entry->second.find(option);
	if (option_entry == scope_entry->second.end()) {
		return false;
	}
	result = option_entry->second;
	return true;
}

bool DuckLakeCatalog::TryGetTableConfigOption(const string &option, string &result, TableIndex table_id) const {
	lock_guard<mutex> guard(config_lock);
	return TryGetOptionInScope(options.table_options, table_id, option, result);
}

DuckLakeOptionScope::DuckLakeOptionScope(const DuckLakeTableEntry &table)
    : DuckLakeOptionScope(table.GetSchemaId(), table.GetTableId(), &table.GetTableOptions()) {
}

bool DuckLakeCatalog::TryGetScopedConfigOption(const string &option, string &result,
                                               const DuckLakeOptionScope &scope) const {
	if (scope.table_options) {
		auto entry = scope.table_options->find(option);
		if (entry != scope.table_options->end()) {
			result = entry->second;
			return true;
		}
	}
	lock_guard<mutex> guard(config_lock);
	// search options in-order: table scope, then schema scope
	return TryGetOptionInScope(options.table_options, scope.table_id, option, result) ||
	       TryGetOptionInScope(options.schema_options, scope.schema_id, option, result);
}

bool DuckLakeCatalog::TryGetConfigOption(const string &option, string &result, const DuckLakeOptionScope &scope) const {
	// search options in-order: table scope, schema scope, then global scope
	if (TryGetScopedConfigOption(option, result, scope)) {
		return true;
	}
	lock_guard<mutex> guard(config_lock);
	auto entry = options.config_options.find(option);
	if (entry == options.config_options.end()) {
		return false;
	}
	result = entry->second;
	return true;
}

idx_t DuckLakeCatalog::ConfiguredInliningRowLimit(ClientContext &context, const DuckLakeOptionScope &scope) const {
	string value_str;
	if (TryGetConfigOption("data_inlining_row_limit", value_str, scope)) {
		return Value(value_str).GetValue<idx_t>();
	}
	// No explicit catalog/schema/table option set, we read the global DuckDB setting
	idx_t row_limit = 10;
	context.TryGetCurrentSetting("ducklake_default_data_inlining_row_limit", row_limit);
	return row_limit;
}

idx_t DuckLakeCatalog::DataInliningRowLimit(ClientContext &context, const DuckLakeOptionScope &scope) const {
	// a REST client at a branch writes rows and deletions to files
	if (OnBranch() && IsREST()) {
		return 0;
	}
	return ConfiguredInliningRowLimit(context, scope);
}

idx_t DuckLakeCatalog::GetTargetFileSize(ClientContext &context, const DuckLakeOptionScope &scope) const {
	Value setting_val;
	if (context.TryGetCurrentSetting("ducklake_target_file_size", setting_val) && !setting_val.IsNull() &&
	    !setting_val.ToString().empty()) {
		return DBConfig::ParseMemoryLimitOrMaximum(setting_val.ToString());
	}
	return GetConfigOption<idx_t>("target_file_size", scope, DEFAULT_TARGET_FILE_SIZE);
}

idx_t DuckLakeCatalog::GetInliningLimit(ClientContext &context, DuckLakeTableEntry &table) {
	return GetInliningLimit(context, table.name, table, table.GetColumns());
}

idx_t DuckLakeCatalog::GetInliningLimit(ClientContext &context, const Identifier &table_name,
                                        const DuckLakeOptionScope &scope, const ColumnList &columns) {
	idx_t limit = ConfiguredInliningRowLimit(context, scope);
	if (limit == 0) {
		return 0;
	}
	string obstacle;
	if (OnBranch() && IsREST()) {
		obstacle = "the DuckLake is attached at a branch through a REST server";
	} else {
		auto &transaction = DuckLakeTransaction::Get(context, *this);
		obstacle = transaction.GetMetadataManager().GetInliningObstacle(columns);
	}
	if (!obstacle.empty()) {
		DUCKDB_LOG_WARNING(context,
		                   "DuckLake writes the rows of table %s to files instead of inlining them, because %s",
		                   table_name, obstacle);
		return 0;
	}
	return limit;
}

bool DuckLakeCatalog::SortOnInsert(const DuckLakeOptionScope &scope) const {
	return GetConfigOption<string>("sort_on_insert", scope, "true") == "true";
}

bool DuckLakeCatalog::AutoCompactEnabled(const DuckLakeOptionScope &scope) const {
	return GetConfigOption<string>("auto_compact", {scope.schema_id, scope.table_id}, "true") == "true";
}

void DuckLakeCatalog::VerifyWritable() const {
	if (GetAttached().IsReadOnly()) {
		throw InvalidInputException("Cannot write to %s, which is attached in read-only mode", GetName());
	}
}

void DuckLakeCatalog::VerifyCheckpointStep(ClientContext &context) const {
	auto checkpoint =
	    context.GetContext().GetRegisteredState().Get<DuckLakeCheckpointState>(DuckLakeCheckpointState::KEY);
	if (!checkpoint || RefersToSameObject(checkpoint->catalog, *this)) {
		return;
	}
	auto &origin = checkpoint->catalog;
	bool writes_branch = OnBranch() && !GetAttached().IsReadOnly();
	if (writes_branch || (origin.OnBranch() && !origin.GetAttached().IsReadOnly())) {
		throw InvalidInputException("%s no longer stands for the attach that this CHECKPOINT was called on", GetName());
	}
}

vector<string> DuckLakeCatalog::ResolveMetadataTarget(DuckLakeTransaction &transaction) {
	auto &metadata_catalog = transaction.GetMetadataCatalog();
	string prefix;
	vector<string> target {options.metadata_path, metadata_catalog.GetDBPath()};
	if (metadata_type.empty() || !options.metadata_parameters.count("type")) {
		DBPathAndType::ExtractExtensionPrefix(target[0], prefix);
	}
	auto type = ExtensionHelper::ApplyExtensionAlias(metadata_type.empty() ? "duckdb" : metadata_type);
	if (!metadata_catalog.InMemory() && (type == "duckdb" || type == "sqlite_scanner")) {
		for (auto &path : target) {
			// SQLite also opens its file where the file system of DuckDB is disabled
			path = LocalFileSystem().CanonicalizePath(GetDatabase().GetContext(), path);
		}
	}
	auto schema = options.metadata_schema.empty() ? transaction.GetDefaultSchemaName() : options.metadata_schema;
	target.push_back(schema.GetIdentifierName());
	target.push_back(std::move(type));
	return target;
}

bool DuckLakeCatalog::VerifySwitchBranch(ClientContext &context) {
	auto switch_branch =
	    context.GetContext().GetRegisteredState().Get<DuckLakeSwitchBranchState>(DuckLakeSwitchBranchState::KEY);
	if (!switch_branch) {
		return false;
	}
	auto &attached = switch_branch->catalog;
	// the open transactions of the DuckLake go on over the same metadata connection
	metadata_query_lock = attached.metadata_query_lock;
	// a switch names the metadata catalog also where the ATTACH of the alias took it
	options.takes_metadata_catalog = attached.options.takes_metadata_catalog;
	auto &transaction = DuckLakeTransaction::Get(context, *this);
	auto metadata_catalog = Catalog::GetCatalogEntry(*transaction.GetConnection().context, MetadataDatabaseName());
	// the transaction still finds a metadata database that another connection has detached or replaced
	auto metadata_database = DatabaseManager::Get(context).GetDatabase(MetadataDatabaseName());
	if (!metadata_catalog || &metadata_catalog->GetAttached() != metadata_database.get() ||
	    ResolveMetadataTarget(transaction) != attached.metadata_target) {
		throw BinderException("Cannot switch the branch of DuckLake %s, its path, secret or metadata catalog no longer "
		                      "matches what was attached: attach it again with ATTACH OR REPLACE, the right path or "
		                      "secret, its other options and a BRANCH",
		                      GetName());
	}
	return true;
}

void DuckLakeCatalog::ThrowUnsupportedOnBranch(const string &what, const string &hint) {
	auto message = StringUtil::Format("A DuckLake attached at a branch does not support %s yet", what);
	if (!hint.empty()) {
		message += ": " + hint;
	}
	throw NotImplementedException(message);
}

void DuckLakeCatalog::VerifyAttachedBranch(const vector<DuckLakeBranchInfo> &branches, bool allow_missing) const {
	if (!OnBranch()) {
		return;
	}
	auto &branch_name = AttachedBranchName();
	auto branch = DuckLakeBranchChain::FindBranch(branches, AttachedBranchId());
	if (branch && StringUtil::CIEquals(branch->name, branch_name)) {
		return;
	}
	// a reset leaves the name under another id, a drop leaves no row of the name
	if (DuckLakeBranchChain::FindBranch(branches, branch_name)) {
		throw InvalidInputException("The branch \"%s\" that DuckLake \"%s\" is attached at was reset: detach "
		                            "and attach it again",
		                            branch_name, GetName().GetIdentifierName());
	}
	// a branch whose row is gone holds no snapshot, the listing of an expiry passes it
	if (branch || !allow_missing) {
		throw InvalidInputException("The branch \"%s\" that DuckLake \"%s\" is attached at was dropped", branch_name,
		                            GetName().GetIdentifierName());
	}
}

string DuckLakeCatalog::GetCatalogToken(DuckLakeTransaction &transaction) {
	lock_guard<mutex> guard(catalog_token_lock);
	if (OnBranch() && catalog_token.empty()) {
		// a copy of the metadata has the same uuid, with another data path or another branch at the id
		auto data_path = FileSystem::GetFileSystem(GetDatabase()).CanonicalizePath(DataPath());
		auto &metadata_manager = transaction.GetMetadataManager();
		string fork;
		auto fork_snapshot = AttachedChain().ForkSnapshot();
		if (fork_snapshot.IsValid()) {
			// a restored backup can give the id to a branch from another commit, the commits of a merge share a time
			auto owner_id = AttachedChain().OwnerOf(fork_snapshot.GetIndex());
			auto fork_time = metadata_manager.GetSnapshotTime(owner_id, fork_snapshot.GetIndex());
			fork = StringUtil::Format("%llu %llu %lld", owner_id, fork_snapshot.GetIndex(), fork_time.value);
		}
		catalog_token =
		    StringUtil::Format("%llu %s %s %s %s", AttachedBranchId(), fork, StringUtil::Lower(AttachedBranchName()),
		                       metadata_manager.GetFirstSchemaUUID(), data_path);
	}
	return catalog_token;
}

void DuckLakeCatalog::VerifyAttachedChain(const vector<DuckLakeBranchInfo> &branches) const {
	VerifyAttachedBranch(branches);
	// a chain that no longer resolves fails as it does at an attach
	bool unchanged = DuckLakeBranchChain::Resolve(branches, AttachedBranchId()).Segments() == attached_chain.Segments();
	if (!unchanged) {
		throw InvalidInputException(
		    "Branch \"%s\" was dropped or changed since it was attached: detach and attach it again",
		    options.branch_name);
	}
}

unique_ptr<LogicalOperator> DuckLakeCatalog::BindAlterAddIndex(Binder &binder, TableCatalogEntry &table_entry,
                                                               unique_ptr<LogicalOperator> plan,
                                                               unique_ptr<CreateIndexInfo> create_info,
                                                               unique_ptr<AlterTableInfo> alter_info) {
	throw NotImplementedException("Adding indexes or constraints is not supported in DuckLake");
}

InlinedDeletionCacheResult DuckLakeCatalog::CheckInlinedDeletionTableCache(TableIndex table_id,
                                                                           DuckLakeSnapshot snapshot) {
	lock_guard<mutex> guard(inlined_deletion_cache_lock);
	if (inlined_deletion_exists.find(table_id.index) != inlined_deletion_exists.end()) {
		return InlinedDeletionCacheResult::EXISTS;
	}
	auto it = inlined_deletion_not_exists.find(table_id.index);
	if (it != inlined_deletion_not_exists.end() && snapshot.snapshot_id <= it->second) {
		return InlinedDeletionCacheResult::DOES_NOT_EXIST;
	}
	return InlinedDeletionCacheResult::UNKNOWN;
}

shared_ptr<const unordered_set<string>>
DuckLakeCatalog::GetInlinedDeletionTables(idx_t snapshot_id, const std::function<unordered_set<string>()> &list) {
	auto cached_listing = [&]() -> shared_ptr<const unordered_set<string>> {
		lock_guard<mutex> guard(inlined_deletion_cache_lock);
		auto entry = inlined_deletion_tables.find(snapshot_id);
		return entry == inlined_deletion_tables.end() ? nullptr : entry->second;
	};
	auto tables = cached_listing();
	if (tables) {
		return tables;
	}
	lock_guard<mutex> listing_guard(inlined_deletion_listing_lock);
	// another caller may have listed the tables while this one waited
	tables = cached_listing();
	if (tables) {
		return tables;
	}
	tables = make_shared_ptr<const unordered_set<string>>(list());
	lock_guard<mutex> guard(inlined_deletion_cache_lock);
	inlined_deletion_tables[snapshot_id] = tables;
	// transactions at a few recent snapshots can read side by side, older listings are dropped
	static constexpr idx_t MAX_LISTED_SNAPSHOTS = 8;
	while (inlined_deletion_tables.size() > MAX_LISTED_SNAPSHOTS) {
		inlined_deletion_tables.erase(inlined_deletion_tables.begin());
	}
	return tables;
}

void DuckLakeCatalog::CacheInlinedDeletionTableResult(TableIndex table_id, DuckLakeSnapshot snapshot, bool exists) {
	lock_guard<mutex> guard(inlined_deletion_cache_lock);
	if (exists) {
		inlined_deletion_exists.insert(table_id.index);
		inlined_deletion_not_exists.erase(table_id.index);
	} else {
		inlined_deletion_not_exists[table_id.index] = snapshot.snapshot_id;
	}
}

DuckLakeTableSchemaVersions DuckLakeCatalog::GetTableSchemaVersions(DuckLakeTransaction &transaction,
                                                                    TableIndex table_id) {
	auto snapshot = transaction.GetSnapshot();
	{
		lock_guard<mutex> guard(schema_version_snapshot_lock);
		auto entry = table_schema_versions.find(table_id.index);
		if (entry != table_schema_versions.end() && entry->second.first == snapshot.schema_version) {
			return entry->second.second;
		}
	}
	auto schema_versions = transaction.GetMetadataManager().GetTableSchemaVersions(table_id, snapshot);
	lock_guard<mutex> guard(schema_version_snapshot_lock);
	table_schema_versions[table_id.index] = make_pair(snapshot.schema_version, schema_versions);
	return schema_versions;
}

bool DuckLakeCatalog::TryGetSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version,
                                                     DuckLakeSnapshot &result) {
	lock_guard<mutex> guard(schema_version_snapshot_lock);
	auto entry = schema_version_row_snapshots.find(make_pair(table_id.index, schema_version));
	if (entry == schema_version_row_snapshots.end()) {
		return false;
	}
	result = DuckLakeSnapshot(entry->second.first, entry->second.second, 0, 0);
	return true;
}

void DuckLakeCatalog::CacheSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version,
                                                    DuckLakeSnapshot snapshot) {
	lock_guard<mutex> guard(schema_version_snapshot_lock);
	schema_version_row_snapshots[make_pair(table_id.index, schema_version)] =
	    make_pair(snapshot.snapshot_id, snapshot.schema_version);
}

bool DuckLakeCatalog::ColumnHoldsValues(TableIndex table_id, FieldIndex column_id, idx_t snapshot_id) {
	lock_guard<mutex> guard(columns_with_values_lock);
	if (!columns_with_values_snapshot.IsValid() || columns_with_values_snapshot.GetIndex() != snapshot_id) {
		return false;
	}
	return columns_with_values.count(make_pair(table_id.index, column_id.index)) > 0;
}

void DuckLakeCatalog::SetColumnHoldsValues(TableIndex table_id, FieldIndex column_id, idx_t snapshot_id) {
	lock_guard<mutex> guard(columns_with_values_lock);
	if (!columns_with_values_snapshot.IsValid() || columns_with_values_snapshot.GetIndex() != snapshot_id) {
		columns_with_values.clear();
		columns_with_values_snapshot = snapshot_id;
	}
	columns_with_values.emplace(table_id.index, column_id.index);
}

void DuckLakeCatalog::AdvanceColumnsWithValues(idx_t snapshot_id) {
	lock_guard<mutex> guard(columns_with_values_lock);
	if (columns_with_values_snapshot.IsValid() && columns_with_values_snapshot.GetIndex() + 1 == snapshot_id) {
		columns_with_values_snapshot = snapshot_id;
	}
}

optional_idx DuckLakeCatalog::OlderColumnsWithValuesSnapshot(TableIndex table_id, FieldIndex column_id,
                                                             idx_t snapshot_id) {
	lock_guard<mutex> guard(columns_with_values_lock);
	if (!columns_with_values_snapshot.IsValid() || columns_with_values_snapshot.GetIndex() >= snapshot_id ||
	    columns_with_values.count(make_pair(table_id.index, column_id.index)) == 0) {
		return optional_idx();
	}
	return columns_with_values_snapshot;
}

static void EraseColumnsOfTables(set<pair<idx_t, idx_t>> &columns, const set<TableIndex> &table_ids) {
	for (auto &table_id : table_ids) {
		auto begin = columns.lower_bound(make_pair(table_id.index, idx_t(0)));
		auto end = columns.lower_bound(make_pair(table_id.index + 1, idx_t(0)));
		columns.erase(begin, end);
	}
}

void DuckLakeCatalog::AdvanceColumnsWithValues(idx_t from_snapshot, idx_t to_snapshot,
                                               optional_ptr<const set<TableIndex>> changed) {
	lock_guard<mutex> guard(columns_with_values_lock);
	if (!columns_with_values_snapshot.IsValid() || columns_with_values_snapshot.GetIndex() != from_snapshot) {
		return;
	}
	if (changed) {
		EraseColumnsOfTables(columns_with_values, *changed);
	} else {
		columns_with_values.clear();
	}
	columns_with_values_snapshot = to_snapshot;
}

void DuckLakeCatalog::ForgetColumnsWithValues(const set<TableIndex> &table_ids) {
	lock_guard<mutex> guard(columns_with_values_lock);
	EraseColumnsOfTables(columns_with_values, table_ids);
}

string DuckLakeCatalog::StatsCacheKey(idx_t next_file_id, TableIndex table_id) const {
	// the instance id alone keeps the keys apart, and the stats do not depend on the name of the DuckLake
	return StringUtil::Format("ducklake:%s:stats:%llu:table:%llu", instance_id, next_file_id, table_id.index);
}

string DuckLakeCatalog::StatsLoadKey(const DuckLakeSnapshot &snapshot) const {
	// only the readers of one snapshot share a load, a commit can change the stats and keep the next file id
	return StringUtil::Format("ducklake:%s:stats:%llu:load:%llu:%llu:%llu", instance_id, snapshot.next_file_id,
	                          snapshot.schema_version, snapshot.branch_id, snapshot.snapshot_id);
}

string DuckLakeCatalog::RecordCountCacheKey(idx_t snapshot_id) const {
	return StringUtil::Format("ducklake:%s:record_counts:%llu", instance_id, snapshot_id);
}

string DuckLakeCatalog::NetRowCountCacheKey(TableIndex table_id) const {
	return StringUtil::Format("ducklake:%s:net_row_count:table:%llu", instance_id, table_id.index);
}

string DuckLakeCatalog::SchemaCacheKey(idx_t schema_version) const {
	// a loaded schema holds the name of the DuckLake, its macros for one, so a new name loads it again
	return StringUtil::Format("ducklake:%s:%s:schema:%llu", instance_id, GetName(), schema_version);
}

void DuckLakeCatalog::InvalidateTableStatsCache(idx_t next_file_id, TableIndex table_id) {
	GetObjectCacheInstance().Delete(StatsCacheKey(next_file_id, table_id));
}

void DuckLakeCatalog::InvalidateTableStatsCaches(const unordered_set<idx_t> &next_file_ids) {
	auto &cache = GetObjectCacheInstance();
	lock_guard<mutex> guard(cache_entries_lock);
	// only the entries this DuckLake put in the object cache can be there
	auto evict = [&](const TrackedStatsEntry &entry) {
		if (next_file_ids.find(entry.next_file_id) == next_file_ids.end()) {
			return false;
		}
		if (!entry.entry.expired()) {
			cache.Delete(StatsCacheKey(entry.next_file_id, entry.table_id));
		}
		return true;
	};
	stats_cache_entries.erase(std::remove_if(stats_cache_entries.begin(), stats_cache_entries.end(), evict),
	                          stats_cache_entries.end());
}

void DuckLakeCatalog::InvalidateSchemaCache(idx_t schema_version) {
	// a load of tables puts their set in the cache again, under the lock so that it does not bring back this one
	lock_guard<mutex> guard(cache_entries_lock);
	GetObjectCacheInstance().Delete(SchemaCacheKey(schema_version));
}

void DuckLakeCatalog::InvalidateNameMapCache(MappingIndex mapping_id) {
	lock_guard<mutex> guard(name_maps_lock);
	name_maps.Remove(mapping_id);
}

ObjectCache &DuckLakeCatalog::GetObjectCacheInstance() {
	return GetDatabase().GetObjectCache();
}

//! The longest a caller waits for the load of another caller, a load that stalls must not hold up every reader
static constexpr int64_t MAX_SHARED_LOAD_WAIT_SECONDS = 30;

DuckLakeCatalog::SharedLoadGuard::SharedLoadGuard(DuckLakeCatalog &catalog_p, string key_p)
    : catalog(catalog_p), key(std::move(key_p)) {
	shared_ptr<SharedLoad> in_progress;
	{
		lock_guard<mutex> guard(catalog.shared_loads_lock);
		auto &slot = catalog.shared_loads[key];
		if (!slot) {
			slot = make_shared_ptr<SharedLoad>();
			load = slot;
			return;
		}
		in_progress = slot;
	}
	unique_lock<mutex> guard(in_progress->lock);
	in_progress->finished_cv.wait_for(guard, std::chrono::seconds(MAX_SHARED_LOAD_WAIT_SECONDS),
	                                  [&]() { return in_progress->finished; });
}

DuckLakeCatalog::SharedLoadGuard::~SharedLoadGuard() {
	if (!load) {
		return;
	}
	{
		lock_guard<mutex> guard(catalog.shared_loads_lock);
		catalog.shared_loads.erase(key);
	}
	{
		lock_guard<mutex> guard(load->lock);
		load->finished = true;
	}
	load->finished_cv.notify_all();
}

void DuckLakeCatalog::PutCacheEntry(string key, shared_ptr<ObjectCacheEntry> entry) {
	lock_guard<mutex> guard(cache_entries_lock);
	TrackCacheEntry(key, entry);
	GetObjectCacheInstance().Put(std::move(key), std::move(entry));
}

void DuckLakeCatalog::TrackCacheEntry(const string &key, const shared_ptr<ObjectCacheEntry> &entry) {
	cache_entries[key] = entry;
	if (cache_entries.size() < cache_entries_prune_size) {
		return;
	}
	for (auto it = cache_entries.begin(); it != cache_entries.end();) {
		if (it->second.expired()) {
			it = cache_entries.erase(it);
		} else {
			++it;
		}
	}
	cache_entries_prune_size = MaxValue<idx_t>(cache_entries_prune_size, cache_entries.size() * 2);
}

void DuckLakeCatalog::PutStatsCacheEntries(idx_t next_file_id,
                                           vector<pair<TableIndex, shared_ptr<ObjectCacheEntry>>> entries) {
	auto &cache = GetObjectCacheInstance();
	lock_guard<mutex> guard(cache_entries_lock);
	for (auto &entry : entries) {
		stats_cache_entries.push_back(TrackedStatsEntry {next_file_id, entry.first, entry.second});
		cache.Put(StatsCacheKey(next_file_id, entry.first), std::move(entry.second));
	}
	if (stats_cache_entries.size() < stats_cache_entries_prune_size) {
		return;
	}
	// the object cache evicts entries on its own, and a put replaces the entry of a key
	auto expired = [](const TrackedStatsEntry &entry) {
		return entry.entry.expired();
	};
	stats_cache_entries.erase(std::remove_if(stats_cache_entries.begin(), stats_cache_entries.end(), expired),
	                          stats_cache_entries.end());
	stats_cache_entries_prune_size = MaxValue<idx_t>(stats_cache_entries_prune_size, stats_cache_entries.size() * 2);
}

void DuckLakeCatalog::EvictCacheEntries() {
	auto &cache = GetObjectCacheInstance();
	lock_guard<mutex> guard(cache_entries_lock);
	for (auto &entry : cache_entries) {
		if (!entry.second.expired()) {
			cache.Delete(entry.first);
		}
	}
	for (auto &entry : stats_cache_entries) {
		if (!entry.entry.expired()) {
			cache.Delete(StatsCacheKey(entry.next_file_id, entry.table_id));
		}
	}
	cache_entries.clear();
	stats_cache_entries.clear();
}

void DuckLakeCatalog::RegisterCatalog(ClientContext &context, bool switches_branch) {
	// these checks run before the metadata database is attached, which replaces any database of the same name
	auto &name = GetAttached().GetName();
	bool replace = options.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	// a main database is registered before it is loaded, so it finds itself
	auto existing = DatabaseManager::Get(GetDatabase()).GetDatabase(name);
	if (!replace && existing && existing.get() != &GetAttached()) {
		throw BinderException("Failed to attach database: database with name %s already exists", name);
	}
	// no attach while the transaction holds writes of a DuckLake it first used under the name or that carries it now
	for (auto &db : MetaTransaction::Get(context).OpenedTransactions()) {
		if (db.get().GetCatalog().GetCatalogType() != "ducklake") {
			continue;
		}
		auto &transaction = Transaction::TryGet(context, db)->Cast<DuckLakeTransaction>();
		if ((transaction.GetNameAtStart() == name || db.get().GetName() == name) && transaction.HasPendingWrites()) {
			throw TransactionException(
			    "Database name %s was already used by a different database in this transaction - commit or "
			    "roll back the transaction before using the name for another database",
			    name);
		}
	}
	attached_catalogs =
	    GetObjectCacheInstance().GetOrCreate<DuckLakeAttachedCatalogs>(DuckLakeAttachedCatalogs::ObjectType());
	// released after the registry lock, a database that loses its last reference unregisters its DuckLake
	vector<shared_ptr<AttachedDatabase>> lookups;
	lock_guard<mutex> guard(attached_catalogs->lock);
	FindMetadataCatalog(lookups, switches_branch);
	for (auto &entry : attached_catalogs->catalogs) {
		auto &other = entry.get();
		auto &other_name = other.GetAttached().GetName();
		if (other_name == name) {
			if (!replace) {
				throw BinderException("Failed to attach database: database with name %s already exists", name);
			}
			continue;
		}
		// only DuckLakes with the same metadata database share their metadata catalog
		if (!switches_branch && OwnsMetadataDatabase() && other.OwnsMetadataDatabase() &&
		    other.MetadataDatabaseName() == MetadataDatabaseName() &&
		    (metadata_database.expired() || other.metadata_database.lock() != metadata_database.lock()) &&
		    (other.options.takes_metadata_catalog || other.MetadataType() != MetadataType() ||
		     other.MetadataPath() != MetadataPath())) {
			throw BinderException("Failed to attach database: metadata catalog %s is already used by database %s - "
			                      "attach this one with a METADATA_CATALOG of its own",
			                      MetadataDatabaseName(), other_name);
		}
	}
	if (OwnsMetadataDatabase() && MetadataDatabaseName() == name) {
		// such a DuckLake would read its metadata from itself
		throw BinderException("Failed to attach database: metadata catalog %s has the name of the DuckLake itself",
		                      MetadataDatabaseName());
	}
	attached_catalogs->catalogs.push_back(*this);
}

//! The device and the id of the file that the path of the database leads to, none if it is gone
static pair<optional_idx, optional_idx> GetFileIdentity(AttachedDatabase &database) {
	auto stats = FileSystem::Get(database).GetStatsIfExists(database.GetCatalog().GetDBPath());
	return stats ? make_pair(stats->device_id, stats->file_id) : pair<optional_idx, optional_idx>();
}

void DuckLakeCatalog::FindMetadataCatalog(vector<shared_ptr<AttachedDatabase>> &lookups, bool switches_branch) {
	for (auto &entry : attached_catalogs->catalogs) {
		auto &other = entry.get();
		// a DETACH takes the registry lock and a rollback drops the name, each before it closes the database
		auto database = other.metadata_database.lock();
		if (!database) {
			continue;
		}
		auto named_database = DatabaseManager::Get(GetDatabase()).GetDatabase(other.MetadataDatabaseName());
		if (named_database != database) {
			lookups.push_back(std::move(named_database));
			continue;
		}
		bool same_name = other.MetadataDatabaseName() == MetadataDatabaseName();
		if (!(same_name || options.hide_metadata_catalog) ||
		    !(switches_branch || DuckLakeInitializer::IsMetadataDatabase(*this, *database))) {
			continue;
		}
		if (options.hide_metadata_catalog && (!same_name || other.options.takes_metadata_catalog)) {
			// an ATTACH that does not name it shares it only while the path leads to the file that a DuckLake opened
			if (!other.metadata_file.second.IsValid() || GetFileIdentity(*database) != other.metadata_file) {
				continue;
			}
			TakeMetadataCatalog(other);
		}
		if (options.access_mode == AccessMode::READ_ONLY && !database->IsReadOnly()) {
			// the metadata database stays writable for the other DuckLake, this one refuses writes itself
			options.access_mode = AccessMode::READ_WRITE;
		}
		metadata_database = database;
		metadata_file = other.metadata_file;
		attached_parameters = other.attached_parameters;
		attaching_transaction = other.attaching_transaction;
		return;
	}
}

void DuckLakeCatalog::TakeMetadataCatalog(DuckLakeCatalog &other) {
	if (!other.attaching_transaction.expired()) {
		throw ResourceInUseException("Failed to attach database: database %s has the same metadata database and its "
		                             "ATTACH is not committed - attach this one after that COMMIT",
		                             other.GetAttached().GetName());
	}
	for (auto &parameter : options.metadata_parameters) {
		auto entry = other.attached_parameters.find(parameter.first);
		if (!StringUtil::CIEquals(parameter.first, "type") &&
		    (entry == other.attached_parameters.end() || !Value::NotDistinctFrom(entry->second, parameter.second))) {
			throw BinderException("Failed to attach database: database %s has the same metadata database and is "
			                      "attached without this META_%s - leave the option out",
			                      other.GetAttached().GetName(), StringUtil::Upper(parameter.first));
		}
	}
	options.metadata_database = other.MetadataDatabaseName();
	options.takes_metadata_catalog = true;
}

void DuckLakeCatalog::SetMetadataDatabase(DuckLakeTransaction &transaction, bool opened) {
	auto &database = transaction.GetMetadataCatalog().GetAttached();
	lock_guard<mutex> guard(attached_catalogs->lock);
	auto &metadata_catalog = database.GetCatalog();
	if (metadata_catalog.IsDuckCatalog() && !metadata_catalog.InMemory() &&
	    metadata_database.lock().get() != &database) {
		metadata_database = database.shared_from_this();
		// a file that is attached READ_ONLY is not shared, DuckDB opens it again for each READ_ONLY ATTACH
		if (opened && !database.IsReadOnly()) {
			metadata_file = GetFileIdentity(database);
		}
		attached_parameters = options.metadata_parameters;
		attaching_transaction = transaction.shared_from_this();
	}
}

bool DuckLakeCatalog::SharesMetadataCatalog() {
	if (!attached_catalogs) {
		return false;
	}
	auto &db_manager = DatabaseManager::Get(GetDatabase());
	// released after the registry lock, a database that loses its last reference unregisters its DuckLake
	vector<shared_ptr<AttachedDatabase>> lookups;
	lock_guard<mutex> guard(attached_catalogs->lock);
	for (auto &entry : attached_catalogs->catalogs) {
		auto &other = entry.get();
		if (&other == this || !other.OwnsMetadataDatabase() ||
		    !(other.MetadataDatabaseName() == MetadataDatabaseName())) {
			continue;
		}
		// a DuckLake whose ATTACH failed stays registered, one under its name has attached its metadata database
		lookups.emplace_back();
		lookups.back() = db_manager.GetDatabase(other.GetAttached().GetName());
		if (lookups.back().get() == &other.GetAttached()) {
			return true;
		}
	}
	return false;
}

bool DuckLakeCatalog::UnregisterCatalog() {
	if (!attached_catalogs) {
		return true;
	}
	lock_guard<mutex> guard(attached_catalogs->lock);
	auto &catalogs = attached_catalogs->catalogs;
	bool metadata_catalog_unused = true;
	for (idx_t i = catalogs.size(); i > 0; i--) {
		auto &other = catalogs[i - 1].get();
		if (&other == this) {
			catalogs.erase_at(i - 1);
		} else if (other.OwnsMetadataDatabase() && other.MetadataDatabaseName() == MetadataDatabaseName()) {
			metadata_catalog_unused = false;
		}
	}
	return metadata_catalog_unused;
}

} // namespace duckdb
