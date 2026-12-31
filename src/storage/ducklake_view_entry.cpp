#include "storage/ducklake_view_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

DuckLakeViewEntry::DuckLakeViewEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info,
                                     TableIndex view_id, string view_uuid_p, string query_sql_p,
                                     LocalChange local_change)
    : ViewCatalogEntry(catalog, schema, info), view_id(view_id), view_uuid(std::move(view_uuid_p)),
      query_sql(std::move(query_sql_p)), local_change(local_change),
      has_column_comments(!info.column_comments_map.empty()) {
}

DuckLakeViewEntry::DuckLakeViewEntry(const DuckLakeViewEntry &parent, CreateViewInfo &info, LocalChange local_change)
    : DuckLakeViewEntry(parent.catalog, parent.schema, info, parent.GetViewId(), parent.GetViewUUID(), parent.query_sql,
                        local_change) {
	oid = parent.oid;
	dialect = parent.dialect;
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	switch (info.type) {
	case AlterType::SET_COMMENT: {
		auto &alter = info.Cast<SetCommentInfo>();
		auto info = GetInfo();
		info->comment = alter.comment_value;
		auto &view_info = info->Cast<CreateViewInfo>();
		return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChangeType::SET_COMMENT);
	}
	case AlterType::ALTER_VIEW: {
		auto &alter_view = info.Cast<AlterViewInfo>();
		switch (alter_view.alter_view_type) {
		case AlterViewType::RENAME_VIEW: {
			auto &rename_view = alter_view.Cast<RenameViewInfo>();
			auto create_info = GetInfo();
			auto &view_info = create_info->Cast<CreateViewInfo>();
			view_info.SetViewName(rename_view.new_view_name);
			// create a complete copy of this view with only the name changed
			return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChangeType::RENAMED);
		}
		default:
			throw NotImplementedException("Unsupported ALTER VIEW type in DuckLake");
		}
	}
	default:
		throw NotImplementedException("Unsupported ALTER type for VIEW");
	}
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::Alter(ClientContext &context, DuckLakeTransaction &transaction,
                                                  AlterInfo &info) {
	if (info.type == AlterType::SET_COLUMN_COMMENT) {
		return Alter(context, transaction, info.Cast<SetColumnCommentInfo>());
	}
	return AlterEntry(context, info);
}

unique_ptr<CatalogEntry> DuckLakeViewEntry::Alter(ClientContext &context, DuckLakeTransaction &transaction,
                                                  SetColumnCommentInfo &info) {
	if (!transaction.GetCatalog().SupportsV1_1Metadata()) {
		throw InvalidInputException("DuckLake 1.0 does not support COMMENT ON COLUMN for views");
	}

	BindView(context);
	auto column_name = ResolveColumnName(info.column_name);
	auto create_info = GetInfo();
	auto &view_info = create_info->Cast<CreateViewInfo>();
	view_info.column_comments_map[column_name] = info.comment_value;
	return make_uniq<DuckLakeViewEntry>(*this, view_info, LocalChange::SetViewColumnComment(column_name));
}

unique_ptr<DuckLakeViewEntry> DuckLakeViewEntry::CopyUnbound() const {
	unique_ptr<CreateInfo> info;
	{
		// the base info does not parse the query, and the lock keeps GetQuery from setting it meanwhile
		lock_guard<mutex> l(lock);
		info = ViewCatalogEntry::GetInfo();
	}
	auto &view_info = info->Cast<CreateViewInfo>();
	view_info.types.clear();
	view_info.names.clear();
	return make_uniq<DuckLakeViewEntry>(*this, view_info, local_change);
}

unique_ptr<CreateInfo> DuckLakeViewEntry::GetInfo() const {
	auto info = ViewCatalogEntry::GetInfo();
	auto &view_info = info->Cast<CreateViewInfo>();
	if (!view_info.query) {
		view_info.query = ParseSelectStatement();
	}
	return info;
}

string DuckLakeViewEntry::ToSQL() const {
	auto qualified_name = schema.GetQualifiedName(name);
	qualified_name.StripCatalog();
	string result = "CREATE VIEW ";
	result += qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	if (!aliases.empty()) {
		result += " (";
		result += StringUtil::Join(aliases, aliases.size(), ", ",
		                           [](const Identifier &alias) { return SQLIdentifier::ToString(alias); });
		result += ")";
	}
	result += " AS ";
	// switcharoo of generic {DUCKLAKE_CATALOG}. with actual catalog name
	result += DuckLakeUtil::ReplaceSkippingQuotes(query_sql, "{DUCKLAKE_CATALOG}.", catalog.GetName() + ".");
	result += ";";
	return result;
}

// LCOV_EXCL_START
unique_ptr<CatalogEntry> DuckLakeViewEntry::Copy(ClientContext &context) const {
	D_ASSERT(!internal);
	auto create_info = GetInfo();

	return make_uniq<DuckLakeViewEntry>(*this, create_info->Cast<CreateViewInfo>(), local_change);
}
// LCOV_EXCL_STOP

unique_ptr<SelectStatement> DuckLakeViewEntry::ParseSelectStatement() const {
	if (!IsDuckDBDialect(dialect)) {
		throw BinderException("View %s has no definition that DuckDB can run, the catalog has one of the dialect %s",
		                      SQLIdentifier::ToString(name.GetIdentifierName()), dialect);
	}
	auto parser = Parser::GetBuiltinParser();
	// switcharoo of generic {DUCKLAKE_CATALOG}. with actual catalog name
	auto resolved_sql = DuckLakeUtil::ReplaceSkippingQuotes(query_sql, "{DUCKLAKE_CATALOG}.", catalog.GetName() + ".");
	return CreateViewInfo::ParseSelect(parser, resolved_sql);
}

const SelectStatement &DuckLakeViewEntry::GetQuery() {
	lock_guard<mutex> l(lock);
	if (!query) {
		// parse the query
		query = ParseSelectStatement();
	}
	return *query;
}

string DuckLakeViewEntry::GetQuerySQL() const {
	return query_sql;
}

void DuckLakeViewEntry::BindView(ClientContext &context, BindViewAction action) {
	try {
		ViewCatalogEntry::BindView(context, action);
	} catch (const std::exception &ex) {
		if (DuckLakeTransaction::IsRefusedBesidePick(ex)) {
			// the scan or call is refused beside a cherry pick or a revert alone, the view keeps its columns
			throw;
		}
		// If binding fails, we reset the view
		UpdateBinding({}, {});
	}
}

} // namespace duckdb
