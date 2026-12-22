//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_view_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"
#include "common/index.hpp"
#include "common/local_change.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"

namespace duckdb {
struct SetCommentInfo;
struct SetColumnCommentInfo;
class DuckLakeTransaction;

class DuckLakeViewEntry : public ViewCatalogEntry {
public:
	DuckLakeViewEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info, TableIndex view_id,
	                  string view_uuid, string query_sql, LocalChange local_change);

public:
	TableIndex GetViewId() const {
		return view_id;
	}
	const string &GetViewUUID() const {
		return view_uuid;
	}
	bool IsTransactionLocal() const {
		return local_change.type != LocalChangeType::NONE;
	}
	LocalChange GetLocalChange() const {
		return local_change;
	}

public:
	unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;

	const SelectStatement &GetQuery() override;
	unique_ptr<CreateInfo> GetInfo() const override;
	string ToSQL() const override;

	void BindView(ClientContext &context, BindViewAction action = BindViewAction::BIND_IF_UNBOUND) override;
	//! Returns an unbound copy without parsing SQL
	unique_ptr<DuckLakeViewEntry> CopyUnbound() const;

	string GetQuerySQL() const;
	const string &GetDialect() const {
		return dialect;
	}
	void SetDialect(string dialect_p) {
		dialect = std::move(dialect_p);
	}
	bool HasColumnComments() const {
		return has_column_comments;
	}

public:
	// ALTER VIEW
	DuckLakeViewEntry(const DuckLakeViewEntry &parent, CreateViewInfo &info, LocalChange local_change);

	unique_ptr<CatalogEntry> Alter(ClientContext &context, DuckLakeTransaction &transaction, AlterInfo &info);

private:
	unique_ptr<CatalogEntry> Alter(ClientContext &context, DuckLakeTransaction &transaction,
	                               SetColumnCommentInfo &info);
	unique_ptr<SelectStatement> ParseSelectStatement() const;

private:
	mutable mutex lock;
	TableIndex view_id;
	string view_uuid;
	string query_sql;
	string dialect = "duckdb";
	LocalChange local_change;
	bool has_column_comments;
};

} // namespace duckdb
