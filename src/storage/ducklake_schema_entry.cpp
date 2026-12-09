#include "storage/ducklake_schema_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/dependency_manager.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "storage/ducklake_catalog.hpp"
#include "common/ducklake_types.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "storage/ducklake_macro_entry.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/optimizer/remote_pushdown_optimizer.hpp"
#include "duckdb/parser/tableref/pivotref.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "functions/ducklake_compaction_functions.hpp"
#include "duckdb/common/identifier.hpp"

namespace duckdb {

DuckLakeSchemaEntry::DuckLakeSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, SchemaIndex schema_id,
                                         string schema_uuid, string data_path_p,
                                         optional_ptr<DuckLakeSchemaEntry> parent_schema_p)
    : SchemaCatalogEntry(catalog, info, parent_schema_p.get()), schema_id(schema_id),
      schema_uuid(std::move(schema_uuid)), data_path(std::move(data_path_p)),
      path_key(ChildPathKey(parent_schema_p.get(), name)) {
}

DuckLakeSchemaEntry::~DuckLakeSchemaEntry() {
	vector<unique_ptr<CatalogEntry>> pending;
	child_schemas.MoveEntriesTo(pending);
	while (!pending.empty()) {
		auto entry = std::move(pending.back());
		pending.pop_back();
		if (entry->type != CatalogType::SCHEMA_ENTRY) {
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}
		entry->Cast<DuckLakeSchemaEntry>().child_schemas.MoveEntriesTo(pending);
	}
}

void DuckLakeSchemaEntry::SetParentSchema(DuckLakeSchemaEntry &parent) {
	parent_schema = &parent;
	path_key = ChildPathKey(parent, name);
}

const string &DuckLakeSchemaEntry::PathKey() const {
	return path_key;
}

string DuckLakeSchemaEntry::ChildPathKey(optional_ptr<const DuckLakeSchemaEntry> parent, const Identifier &name) {
	auto key = SQLQuotedIdentifier::ToString(name);
	if (!parent) {
		return key;
	}
	return parent->PathKey() + "." + key;
}

unique_ptr<CreateInfo> DuckLakeSchemaEntry::GetInfo() const {
	auto result = SchemaCatalogEntry::GetInfo();
	result->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	return result;
}

bool DuckLakeSchemaEntry::HandleCreateConflict(CatalogTransaction transaction, CatalogType catalog_type,
                                               const Identifier &entry_name, CreateInfo &info) {
	auto existing_entry = GetEntry(transaction, catalog_type, entry_name);
	if (!existing_entry) {
		// no conflict
		return true;
	}
	switch (info.on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		throw CatalogException::EntryAlreadyExists(existing_entry->type, entry_name);
	case OnCreateConflict::IGNORE_ON_CONFLICT:
		// ignore - skip without throwing an error
		return false;
	case OnCreateConflict::REPLACE_ON_CONFLICT: {
		if (info.dependencies.Contains(*existing_entry)) {
			throw CatalogException("CREATE OR REPLACE is not allowed to depend on itself");
		}
		if (existing_entry->type != catalog_type) {
			throw CatalogException("Existing object %s is of type %s, trying to replace with type %s", entry_name,
			                       CatalogTypeToString(existing_entry->type), CatalogTypeToString(catalog_type));
		}
		// try to drop the entry prior to creating
		DropInfo info;
		info.type = catalog_type;
		info.SetName(entry_name);
		DropEntry(transaction.GetContext(), info, true);
		break;
	}
	default:
		throw InternalException("Unsupported conflict type");
	}
	return true;
}

optional_ptr<CatalogEntry>
DuckLakeSchemaEntry::CreateTableExtended(CatalogTransaction transaction, BoundCreateTableInfo &info, string table_uuid,
                                         string table_data_path, unique_ptr<DuckLakePartition> prebuilt_partition_data,
                                         unique_ptr<DuckLakeSort> prebuilt_sort_data,
                                         map<string, string> prebuilt_table_options, vector<Value> initial_defaults) {
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	auto &base_info = info.Base();
	// check if we have an existing entry with this name
	if (!HandleCreateConflict(transaction, CatalogType::TABLE_ENTRY, base_info.GetTableName(), base_info)) {
		return nullptr;
	}
	//! get a local table-id
	auto table_id = TableIndex(duck_transaction.GetLocalCatalogId());
	// generate field ids based on the column ids
	idx_t column_id = 1;
	auto field_data =
	    DuckLakeFieldData::FromColumns(base_info.columns, column_id, transaction.GetContext(), initial_defaults);
	vector<DuckLakeInlinedTableInfo> inlined_tables;
	auto table_entry = make_uniq<DuckLakeTableEntry>(ParentCatalog(), *this, base_info, table_id, std::move(table_uuid),
	                                                 std::move(table_data_path), std::move(field_data), column_id,
	                                                 std::move(inlined_tables), LocalChangeType::CREATED);
	// CTAS passes prebuilt specs (ids must match the on-disk files); plain CREATE rebuilds from the inline clauses.
	if (prebuilt_partition_data) {
		table_entry->SetPartitionData(std::move(prebuilt_partition_data));
	} else if (!base_info.partition_keys.empty()) {
		table_entry->SetPartitionData(DuckLakeTableEntry::BuildPartitionData(
		    duck_transaction, table_entry->GetColumns(), table_entry->GetFieldData(), base_info.partition_keys));
	}
	if (prebuilt_sort_data) {
		table_entry->SetSortData(std::move(prebuilt_sort_data));
	} else if (!base_info.sort_keys.empty()) {
		table_entry->SetSortData(
		    DuckLakeTableEntry::BuildSortData(duck_transaction, table_entry->GetColumns(), base_info.sort_keys));
	}
	if (!prebuilt_table_options.empty()) {
		table_entry->SetTableOptions(std::move(prebuilt_table_options));
	} else if (!base_info.options.empty()) {
		table_entry->SetTableOptions(DuckLakeTableEntry::ParseTableOptions(
		    transaction.GetContext(), catalog.Cast<DuckLakeCatalog>(), base_info.options, table_entry->GetColumns(),
		    table_entry->GetFieldData(), table_entry->GetPartitionData().get(), base_info.GetTableName()));
	}
	DuckLakeUtil::ValidateNoInlinedSystemColumns(catalog.Cast<DuckLakeCatalog>(), transaction.GetContext(), schema_id,
	                                             table_entry->GetColumns(), &table_entry->GetTableOptions());
	duck_transaction.GetMetadataManager().OnCreateTable(*this, base_info, *table_entry);
	auto result = table_entry.get();
	duck_transaction.CreateEntry(std::move(table_entry));
	return result;
}

string DuckLakeSchemaEntry::GenerateTableDataPath(const string &table_uuid, const string &table_name) const {
	auto &duck_catalog = catalog.Cast<DuckLakeCatalog>();
	return DataPath() + duck_catalog.GeneratePathFromName(table_uuid, table_name);
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateTable(CatalogTransaction transaction,
                                                            BoundCreateTableInfo &info) {
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	auto &base_info = info.Base();
	auto table_uuid = duck_transaction.GenerateUUID();
	auto table_data_path = GenerateTableDataPath(table_uuid, base_info.GetTableName().GetIdentifierName());
	return CreateTableExtended(transaction, info, std::move(table_uuid), std::move(table_data_path));
}

bool DuckLakeSchemaEntry::CatalogTypeIsSupported(CatalogType type) {
	switch (type) {
	case CatalogType::SCHEMA_ENTRY:
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::MACRO_ENTRY:
		return true;
	default:
		return false;
	}
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                               CreateFunctionInfo &info) {
	auto &create_macro_info = info.Cast<CreateMacroInfo>();
	auto &ducklake_catalog = ParentCatalog().Cast<DuckLakeCatalog>();
	auto version = ducklake_catalog.GetDuckLakeVersion();
	for (auto &macro : create_macro_info.macros) {
		for (auto &type : macro->types) {
			DuckLakeTypes::CheckSupportedType(type, version);
			if (DuckLakeTypes::IsNested(type) && !ducklake_catalog.SupportsV1_1Metadata()) {
				ThrowUnsupportedByVersion(version, "nested macro parameter types");
			}
		}
		for (auto &entry : macro->default_parameters) {
			Value default_value;
			if (DuckLakeUtil::TryGetLiteralValue(*entry.second, default_value)) {
				DuckLakeTypes::CheckSupportedType(default_value.IsNull() ? LogicalType::SQLNULL : default_value.type(),
				                                  version);
			}
			if (!ducklake_catalog.SupportsV1_1Metadata() &&
			    !DuckLakeUtil::TryGetMacroDefaultLiteral(*entry.second, default_value)) {
				ThrowUnsupportedByVersion(version, "macro parameter defaults that are not scalar constants");
			}
		}
	}
	if (info.type != CatalogType::MACRO_ENTRY && info.type != CatalogType::TABLE_MACRO_ENTRY) {
		throw NotImplementedException("DuckLake does not support %s functions", CatalogTypeToString(info.type));
	}
	auto macro_type = info.type == CatalogType::MACRO_ENTRY ? MacroType::SCALAR_MACRO : MacroType::TABLE_MACRO;
	for (auto &macro : create_macro_info.macros) {
		if (macro->type != macro_type) {
			throw InvalidInputException("Macro %s cannot mix scalar and table implementations",
			                            SQLIdentifier::ToString(info.GetFunctionName()));
		}
	}
	auto macro_entry = MacroCatalogEntry::Create(ParentCatalog(), *this, create_macro_info);
	// We check if there is a conflict, as multi-macro implementations are only supported if they do not exist yet
	if (!HandleCreateConflict(transaction, info.type, info.GetFunctionName(), info)) {
		return nullptr;
	}
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	auto result = macro_entry.get();
	duck_transaction.CreateEntry(std::move(macro_entry));
	duck_transaction.GetMetadataManager().OnCreateMacro(result->Cast<MacroCatalogEntry>());
	return result;
}

// LCOV_EXCL_START
optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                            TableCatalogEntry &table) {
	// LCOV_EXCL_STOP
	throw NotImplementedException("DuckLake does not support indexes");
}

//! The references of a pivot keep their catalog qualifier after binding, every other one is stripped
static void StripCatalogFromPivots(QueryNode &node, const Identifier &catalog_name);

static void StripCatalogFromPivots(ParsedExpression &expr, const Identifier &catalog_name) {
	RemotePushdownOptimizer::StripCatalogName(expr, catalog_name);
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		StripCatalogFromPivots(*expr.Cast<SubqueryExpression>().SubqueryMutable()->node, catalog_name);
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](unique_ptr<ParsedExpression> &child) { StripCatalogFromPivots(*child, catalog_name); });
}

static void StripCatalogFromPivots(QueryNode &node, const Identifier &catalog_name) {
	auto strip_expression = [&](unique_ptr<ParsedExpression> &expr) {
		StripCatalogFromPivots(*expr, catalog_name);
	};
	auto strip_ref = [&](TableRef &ref) {
		RemotePushdownOptimizer::StripCatalogName(ref, catalog_name);
		if (ref.type != TableReferenceType::PIVOT) {
			return;
		}
		for (auto &pivot : ref.Cast<PivotRef>().pivots) {
			for (auto &expr : pivot.pivot_expressions) {
				StripCatalogFromPivots(*expr, catalog_name);
			}
			for (auto &entry : pivot.entries) {
				if (entry.expr) {
					StripCatalogFromPivots(*entry.expr, catalog_name);
				}
			}
		}
	};
	ParsedExpressionIterator::EnumerateQueryNodeChildren(node, strip_expression, strip_ref);
}

static bool HasSameSpelling(const vector<Identifier> &left, const vector<Identifier> &right) {
	if (left.size() != right.size()) {
		return false;
	}
	for (idx_t i = 0; i < left.size(); i++) {
		if (left[i].GetIdentifierName() != right[i].GetIdentifierName()) {
			return false;
		}
	}
	return true;
}

//! Equal types can spell the names of their nested fields differently
static bool HasSameTypes(const vector<LogicalType> &left, const vector<LogicalType> &right) {
	if (left.size() != right.size()) {
		return false;
	}
	for (idx_t i = 0; i < left.size(); i++) {
		if (!left[i].EqualsIncludingCollation(right[i]) || left[i].ToString() != right[i].ToString()) {
			return false;
		}
	}
	return true;
}

static bool IsIdenticalView(DuckLakeViewEntry &view, const CreateViewInfo &info, const string &query_sql) {
	if (!IsDuckDBDialect(view.GetDialect()) || view.GetQuerySQL() != query_sql ||
	    info.binding_mode != CreateViewBindingMode::BIND_ON_CREATE ||
	    view.name.GetIdentifierName() != info.GetViewName().GetIdentifierName() ||
	    !HasSameSpelling(view.aliases, info.aliases) || !Value::NotDistinctFrom(view.comment, info.comment) ||
	    view.tags != info.tags || view.HasColumnComments() || !info.column_comments_map.empty()) {
		return false;
	}
	auto columns = view.GetColumnInfo();
	return !columns || (HasSameTypes(columns->types, info.types) && HasSameSpelling(columns->names, info.names));
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	return CreateViewExtended(transaction, info, string());
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateViewExtended(CatalogTransaction transaction, CreateViewInfo &info,
                                                                   string view_uuid) {
	if (info.security_type == ViewSecurityType::SECURE_VIEW) {
		throw NotImplementedException("DuckLake does not support secure views");
	}
	StripCatalogFromPivots(*info.query->node, ParentCatalog().GetName());
	auto query_sql = info.query->ToString();
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		auto existing_entry = GetEntry(transaction, CatalogType::VIEW_ENTRY, info.GetViewName());
		// a definition that depends on the view is rejected by the conflict handling below
		if (existing_entry && existing_entry->type == CatalogType::VIEW_ENTRY &&
		    !info.dependencies.Contains(*existing_entry)) {
			auto &existing_view = existing_entry->Cast<DuckLakeViewEntry>();
			if (IsIdenticalView(existing_view, info, query_sql)) {
				if (!existing_view.GetColumnInfo()) {
					// keep the binding of the replacement instead of binding the query again
					existing_view.UpdateBinding(info.types, info.names);
				}
				return existing_entry;
			}
		}
	}
	// check if we have an existing entry with this name
	if (!HandleCreateConflict(transaction, CatalogType::VIEW_ENTRY, info.GetViewName(), info)) {
		return nullptr;
	}
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	// get a local view-id
	auto view_id = TableIndex(duck_transaction.GetLocalCatalogId());
	if (view_uuid.empty()) {
		view_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	}

	auto view_entry = make_uniq<DuckLakeViewEntry>(ParentCatalog(), *this, info, view_id, std::move(view_uuid),
	                                               query_sql, LocalChangeType::CREATED);
	auto result = view_entry.get();
	duck_transaction.CreateEntry(std::move(view_entry));
	duck_transaction.GetMetadataManager().OnCreateView(*result);
	return result;
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                               CreateSequenceInfo &info) {
	throw NotImplementedException("DuckLake does not support sequences");
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	throw NotImplementedException("DuckLake does not support user-defined types");
}

namespace {

constexpr const char *NOT_A_TABLE_MESSAGE = "Cannot use ALTER TABLE on entry %s - it is not a table";
constexpr const char *NOT_A_VIEW_MESSAGE = "Cannot use ALTER VIEW on entry %s - it is not a view";

template <class T>
optional_ptr<T> TryGetAlterEntry(DuckLakeSchemaEntry &schema, CatalogTransaction catalog_transaction,
                                 const AlterInfo &alter) {
	optional_ptr<CatalogEntry> entry = schema.GetEntry(catalog_transaction, T::Type, alter.GetQualifiedName().Name());
	if (!entry || entry->type != T::Type) {
		return nullptr;
	}
	return entry->Cast<T>();
}

template <class T>
T &GetAlterEntry(DuckLakeSchemaEntry &schema, CatalogTransaction catalog_transaction, const AlterInfo &alter,
                 const char *wrong_type_message) {
	auto entry = TryGetAlterEntry<T>(schema, catalog_transaction, alter);
	if (!entry) {
		throw BinderException(wrong_type_message, alter.GetQualifiedName().Name());
	}
	return *entry;
}

bool TryApplySetColumnCommentToTable(DuckLakeTransaction &transaction, CatalogTransaction catalog_transaction,
                                     DuckLakeSchemaEntry &schema, SetColumnCommentInfo &alter) {
	auto table = TryGetAlterEntry<DuckLakeTableEntry>(schema, catalog_transaction, alter);
	if (!table) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	auto new_table = table->Alter(transaction, alter);
	transaction.AlterEntry(*table, std::move(new_table));
	return true;
}

void ApplySetColumnCommentToTable(DuckLakeTransaction &transaction, CatalogTransaction catalog_transaction,
                                  DuckLakeSchemaEntry &schema, SetColumnCommentInfo &alter,
                                  const char *not_a_table_message) {
	if (!TryApplySetColumnCommentToTable(transaction, catalog_transaction, schema, alter)) {
		throw BinderException(not_a_table_message, alter.GetQualifiedName().Name());
	}
}

void ApplySetColumnCommentToView(DuckLakeTransaction &transaction, CatalogTransaction catalog_transaction,
                                 DuckLakeSchemaEntry &schema, SetColumnCommentInfo &alter,
                                 const char *not_a_view_message) {
	auto &view = GetAlterEntry<DuckLakeViewEntry>(schema, catalog_transaction, alter, not_a_view_message);
	auto new_view = view.Alter(transaction, alter);
	transaction.AlterEntry(view, std::move(new_view));
}

//! The table or view that an alter changes, null if there is none
optional_ptr<CatalogEntry> GetAlterTarget(DuckLakeSchemaEntry &schema, CatalogTransaction catalog_transaction,
                                          const AlterInfo &info) {
	CatalogType type = CatalogType::INVALID;
	switch (info.type) {
	case AlterType::ALTER_TABLE:
		type = CatalogType::TABLE_ENTRY;
		break;
	case AlterType::ALTER_VIEW:
		type = CatalogType::VIEW_ENTRY;
		break;
	case AlterType::SET_COMMENT:
		type = info.Cast<SetCommentInfo>().entry_catalog_type;
		break;
	case AlterType::SET_COLUMN_COMMENT:
		type = info.Cast<SetColumnCommentInfo>().catalog_entry_type;
		break;
	default:
		// LCOV_EXCL_START
		// Alter refuses the other types
		return nullptr;
		// LCOV_EXCL_STOP
	}
	if (type == CatalogType::TABLE_ENTRY || type == CatalogType::INVALID) {
		auto table = TryGetAlterEntry<DuckLakeTableEntry>(schema, catalog_transaction, info);
		if (table) {
			return table.get();
		}
		if (type == CatalogType::TABLE_ENTRY) {
			return nullptr;
		}
	}
	if (type == CatalogType::VIEW_ENTRY || type == CatalogType::INVALID) {
		return TryGetAlterEntry<DuckLakeViewEntry>(schema, catalog_transaction, info).get();
	}
	return nullptr;
}

} // namespace

void DuckLakeSchemaEntry::Alter(CatalogTransaction catalog_transaction, AlterInfo &info) {
	auto &context = catalog_transaction.GetContext();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	// recorded before the alter is applied, applying it can move expressions out of the info
	auto alter_target = GetAlterTarget(*this, catalog_transaction, info);
	if (alter_target) {
		transaction.GetMetadataManager().OnAlterEntry(*alter_target, info);
	}
	switch (info.type) {
	case AlterType::ALTER_TABLE: {
		auto &alter = info.Cast<AlterTableInfo>();
		auto &table = GetAlterEntry<DuckLakeTableEntry>(*this, catalog_transaction, alter, NOT_A_TABLE_MESSAGE);
		auto new_table = table.Alter(context, transaction, alter);
		if (alter.alter_table_type == AlterTableType::RENAME_TABLE) {
			auto existing_table = GetEntry(catalog_transaction, CatalogType::TABLE_ENTRY, new_table->name);
			if (alter.GetQualifiedName().Name() != new_table->name && existing_table) {
				throw CatalogException("Could not rename %s to %s: another entry with this name already exists!",
				                       alter.GetQualifiedName().Name(), new_table->name);
			}
		}
		transaction.AlterEntry(table, std::move(new_table));
		break;
	}
	case AlterType::ALTER_VIEW: {
		auto &alter = info.Cast<AlterViewInfo>();
		auto &view = GetAlterEntry<DuckLakeViewEntry>(*this, catalog_transaction, alter, NOT_A_VIEW_MESSAGE);
		auto new_view = view.AlterEntry(context, alter);
		if (alter.alter_view_type == AlterViewType::RENAME_VIEW) {
			// We must check if this view name does not yet exist.
			auto existing_view = GetEntry(catalog_transaction, CatalogType::VIEW_ENTRY, new_view->name);
			if (alter.GetQualifiedName().Name() != new_view->name && existing_view) {
				throw CatalogException("Could not rename view %s to %s: another entry with this name already exists!",
				                       alter.GetQualifiedName().Name(), new_view->name);
			}
		}
		transaction.AlterEntry(view, std::move(new_view));
		break;
	}
	case AlterType::SET_COMMENT: {
		auto &alter = info.Cast<SetCommentInfo>();
		switch (alter.entry_catalog_type) {
		case CatalogType::TABLE_ENTRY: {
			auto &table = GetAlterEntry<DuckLakeTableEntry>(*this, catalog_transaction, alter, NOT_A_TABLE_MESSAGE);
			auto new_table = table.Alter(transaction, alter);
			transaction.AlterEntry(table, std::move(new_table));
			break;
		}
		case CatalogType::VIEW_ENTRY: {
			auto &view = GetAlterEntry<DuckLakeViewEntry>(*this, catalog_transaction, alter, NOT_A_VIEW_MESSAGE);
			auto new_view = view.AlterEntry(context, alter);
			transaction.AlterEntry(view, std::move(new_view));
			break;
		}
		default:
			throw BinderException("Unsupported catalog type for SET COMMENT in DuckLake");
		}
		break;
	}
	case AlterType::SET_COLUMN_COMMENT: {
		auto &alter = info.Cast<SetColumnCommentInfo>();
		if (alter.catalog_entry_type == CatalogType::VIEW_ENTRY) {
			ApplySetColumnCommentToView(transaction, catalog_transaction, *this, alter,
			                            "Cannot comment on columns for entry %s - it is not a view");
		} else if (alter.catalog_entry_type == CatalogType::TABLE_ENTRY) {
			ApplySetColumnCommentToTable(transaction, catalog_transaction, *this, alter,
			                             "Cannot comment on columns for entry %s - it is not a table");
		} else if (!TryApplySetColumnCommentToTable(transaction, catalog_transaction, *this, alter)) {
			// LCOV_EXCL_START
			ApplySetColumnCommentToView(transaction, catalog_transaction, *this, alter,
			                            "Cannot comment on columns for entry %s - could not find table or view");
			// LCOV_EXCL_STOP
		}
		break;
	}
	default:
		throw BinderException("Unsupported ALTER type for DuckLake");
	}
}

void DuckLakeSchemaEntry::Scan(ClientContext &context, CatalogType type,
                               const std::function<void(CatalogEntry &)> &callback) {
	if (!CatalogTypeIsSupported(type)) {
		return;
	}
	auto &duck_transaction = DuckLakeTransaction::Get(context, ParentCatalog());
	if (type == CatalogType::SCHEMA_ENTRY) {
		for (auto &child : duck_transaction.GetTransactionLocalChildSchemas(*this)) {
			callback(child.get());
		}
		for (auto &entry : child_schemas.GetEntries()) {
			if (duck_transaction.IsDeleted(*entry.second)) {
				continue;
			}
			callback(*entry.second);
		}
		return;
	}
	// scan transaction-local entries
	auto local_set = duck_transaction.GetTransactionLocalEntries(type, schema_id);
	if (local_set) {
		for (auto &entry : local_set->GetEntries()) {
			callback(*entry.second);
		}
	}
	// scan committed entries
	auto &catalog_set = GetCatalogSet(type);
	for (auto &entry : catalog_set.GetEntries()) {
		if (duck_transaction.IsDeleted(*entry.second) || duck_transaction.IsRenamed(*entry.second)) {
			continue;
		}
		if (local_set && local_set->GetEntry(entry.second->name)) {
			// this entry exists in both the local and global set - emit only the transaction-local entry
			continue;
		}
		if (entry.second->type == CatalogType::VIEW_ENTRY) {
			callback(duck_transaction.GetTransactionView(entry.second->Cast<DuckLakeViewEntry>()));
			continue;
		}
		callback(*entry.second);
	}
}

void DuckLakeSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	auto &catalog_set = GetCatalogSet(type);
	for (auto &entry : catalog_set.GetEntries()) {
		callback(*entry.second);
	}
}

//! The first of the names the expression calls, matched by name alone, as a default resolves through the table
//! schema and the search path, and x.f() can be f(x)
static Identifier CalledFunctionIn(const ParsedExpression &expr, const identifier_set_t &names) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		Identifier name = expr.Cast<FunctionExpression>().GetQualifiedName().Name();
		if (names.count(name)) {
			return name;
		}
	}
	Identifier called;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		if (called.empty()) {
			called = CalledFunctionIn(child, names);
		}
	});
	return called;
}

static Identifier SortKeyCallsFunctionIn(const DuckLakeSort &sort_data, const identifier_set_t &names) {
	for (auto &order : DuckLakeCompactor::ParseSortOrders(sort_data)) {
		auto called = CalledFunctionIn(*order.expression, names);
		if (!called.empty()) {
			return called;
		}
	}
	return Identifier();
}

//! A table can no longer be written or flushed once a macro that its defaults or sort key call is dropped
static void ThrowIfTableCallsMacro(ClientContext &context, Catalog &catalog, const identifier_set_t &macro_names,
                                   const reference_set_t<SchemaCatalogEntry> &dropped_schemas = {}) {
	catalog.ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		if (dropped_schemas.find(schema) != dropped_schemas.end()) {
			return;
		}
		schema.Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type != CatalogType::TABLE_ENTRY) {
				return;
			}
			auto &table = entry.Cast<DuckLakeTableEntry>();
			for (auto &column : table.GetColumns().Logical()) {
				if (!column.HasDefaultValue()) {
					continue;
				}
				auto called = CalledFunctionIn(column.DefaultValue(), macro_names);
				if (!called.empty()) {
					throw DependencyException(
					    "Cannot drop macro %s because the default of column %s of table %s calls it", called,
					    column.Name(), entry.name);
				}
			}
			auto sort_data = table.GetSortData();
			if (!sort_data) {
				return;
			}
			auto called = SortKeyCallsFunctionIn(*sort_data, macro_names);
			if (!called.empty()) {
				throw DependencyException("Cannot drop macro %s because the sort key of table %s calls it", called,
				                          entry.name);
			}
		});
	});
}

void DuckLakeSchemaEntry::ThrowIfTablesCallMacros(ClientContext &context, Catalog &catalog,
                                                  const identifier_set_t &macro_names) {
	ThrowIfTableCallsMacro(context, catalog, macro_names);
}

void DuckLakeSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	DropEntry(context, info, false);
}

void DuckLakeSchemaEntry::DropEntry(ClientContext &context, DropInfo &info, bool replacing) {
	if (info.cascade) {
		throw NotImplementedException("Cascade Drop not supported in DuckLake");
	}
	auto catalog_entry = GetEntry(GetCatalogTransaction(context), info.type, info.GetQualifiedName().Name());
	if (!catalog_entry) {
		// LCOV_EXCL_START
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			return;
		}
		throw InternalException("Failed to drop entry %s - could not find entry", info.GetQualifiedName().Name());
		// LCOV_EXCL_STOP
	}
	if (catalog_entry->type != info.type) {
		throw CatalogException("Existing object %s is of type %s, trying to drop type %s", catalog_entry->name,
		                       CatalogTypeToString(catalog_entry->type), CatalogTypeToString(info.type));
	}
	// a replaced macro stays callable
	if (info.type == CatalogType::MACRO_ENTRY && !replacing) {
		ThrowIfTableCallsMacro(context, catalog, identifier_set_t {Identifier(catalog_entry->name)});
	}
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	transaction.DropEntry(*catalog_entry);
}

optional_ptr<CatalogEntry> DuckLakeSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                            const EntryLookupInfo &lookup_info) {
	auto catalog_type = lookup_info.GetCatalogType();
	auto &entry_name = lookup_info.GetEntryIdentifier();
	if (catalog_type == CatalogType::TABLE_FUNCTION_ENTRY) {
		auto entry = TryLoadBuiltInFunction(entry_name);
		if (entry) {
			return entry;
		}
	}
	if (!CatalogTypeIsSupported(catalog_type)) {
		return nullptr;
	}
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	auto at_clause = lookup_info.GetAtClause();
	if (!at_clause) {
		auto transaction_entry = catalog_type == CatalogType::SCHEMA_ENTRY
		                             ? duck_transaction.GetTransactionLocalSchema(*this, entry_name)
		                             : duck_transaction.GetTransactionLocalEntry(catalog_type, schema_id, entry_name);
		if (transaction_entry) {
			return transaction_entry;
		}
	}
	auto &catalog_set = GetCatalogSet(catalog_type);
	auto entry = catalog_set.GetEntry(entry_name);
	if (!entry) {
		return nullptr;
	}
	if (!at_clause && (duck_transaction.IsDeleted(*entry) || duck_transaction.IsRenamed(*entry))) {
		return nullptr;
	}
	if (!at_clause && entry->type == CatalogType::VIEW_ENTRY) {
		return duck_transaction.GetTransactionView(entry->Cast<DuckLakeViewEntry>());
	}
	return *entry;
}

void DuckLakeSchemaEntry::AddEntry(CatalogType type, unique_ptr<CatalogEntry> entry) {
	auto &catalog_set = GetCatalogSet(type);
	catalog_set.CreateEntry(std::move(entry));
}

void DuckLakeSchemaEntry::TryDropSchema(CatalogTransaction transaction, bool cascade) {
	if (!cascade) {
		vector<reference<CatalogEntry>> dependents;
		for (auto type : {CatalogType::SCHEMA_ENTRY, CatalogType::TABLE_ENTRY, CatalogType::MACRO_ENTRY,
		                  CatalogType::TABLE_MACRO_ENTRY}) {
			Scan(transaction.GetContext(), type, [&](CatalogEntry &entry) { dependents.emplace_back(entry); });
		}
		if (dependents.empty()) {
			return;
		}
		throw CatalogException(DependencyManager::FormatDropError(*this, dependents));
	}
	vector<reference<CatalogEntry>> entries;
	ScanSchemaTree(transaction, [&](SchemaCatalogEntry &schema) {
		if (&schema != this) {
			entries.emplace_back(schema);
		}
		for (auto type : {CatalogType::TABLE_ENTRY, CatalogType::MACRO_ENTRY, CatalogType::TABLE_MACRO_ENTRY}) {
			schema.Scan(transaction.GetContext(), type, [&](CatalogEntry &entry) { entries.emplace_back(entry); });
		}
	});
	reference_set_t<SchemaCatalogEntry> dropped_schemas;
	identifier_set_t dropped_macros;
	ScanSchemaTree(transaction, [&](SchemaCatalogEntry &schema) {
		dropped_schemas.insert(schema);
		schema.Scan(transaction.GetContext(), CatalogType::MACRO_ENTRY,
		            [&](CatalogEntry &entry) { dropped_macros.insert(Identifier(entry.name)); });
	});
	if (!dropped_macros.empty()) {
		ThrowIfTableCallsMacro(transaction.GetContext(), ParentCatalog(), dropped_macros, dropped_schemas);
	}
	auto &duck_transaction = transaction.transaction->Cast<DuckLakeTransaction>();
	for (idx_t i = entries.size(); i > 0; i--) {
		duck_transaction.DropEntry(entries[i - 1].get());
	}
}

DuckLakeCatalogSet &DuckLakeSchemaEntry::GetCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::SCHEMA_ENTRY:
		return child_schemas;
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return tables;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return scalar_macros;
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return table_macros;
	default:
		throw NotImplementedException("Unsupported catalog type %s for DuckLake", CatalogTypeToString(type));
	}
}

} // namespace duckdb
