//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_field_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/types/value.hpp"
#include "common/index.hpp"
#include "duckdb/parser/parsed_expression.hpp"

namespace duckdb {
struct AlterTableInfo;
struct DuckLakeColumnStats;
struct SetPartitionedByInfo;
class ClientContext;
class DuckLakeTransaction;
class ColumnDefinition;
class ColumnList;

struct DuckLakeColumnData {
	FieldIndex id;
	Value initial_default;
	//! The initial default from before the type of the field got a time zone, which the catalog casts in UTC
	Value zoneless_default;
	unique_ptr<ParsedExpression> default_value;
	DuckLakeColumnData Copy() const {
		DuckLakeColumnData copy;
		copy.id = id;
		copy.initial_default = initial_default;
		copy.zoneless_default = zoneless_default;

		if (default_value) {
			copy.default_value = default_value->Copy();
		}
		return copy;
	}
};

class DuckLakeFieldId {
public:
	DuckLakeFieldId(DuckLakeColumnData column_data, Identifier name, LogicalType type);
	DuckLakeFieldId(DuckLakeColumnData column_data, Identifier name, LogicalType type,
	                vector<unique_ptr<DuckLakeFieldId>> children);

	FieldIndex GetFieldIndex() const {
		return column_data.id;
	}
	const DuckLakeColumnData &GetColumnData() const {
		return column_data;
	}
	const Identifier &Name() const {
		return name;
	}
	const LogicalType &Type() const {
		return type;
	}
	bool HasChildren() const {
		return !children.empty();
	}
	const vector<unique_ptr<DuckLakeFieldId>> &Children() const {
		return children;
	}
	const DuckLakeFieldId &GetChildByIndex(idx_t index) const;
	optional_ptr<const DuckLakeFieldId> GetChildByName(const Identifier &name) const;
	//! Whether both have the same type and the same (nested) field ids
	bool HasSameFields(const DuckLakeFieldId &other) const;
	unique_ptr<DuckLakeFieldId> Copy() const;
	unique_ptr<ParsedExpression> GetDefault() const;
	//! The value of this field in rows written before it existed
	unique_ptr<ParsedExpression> GetInitialDefault() const;
	//! The value of this field in inlined rows that its transaction wrote before it existed, in the time zone of the
	//! session
	Value GetInlinedDefault(ClientContext &context) const;

	//! The context casts the default to its initial value in the time zone of the session, unless initial_default is
	//! set
	static unique_ptr<DuckLakeFieldId> FieldIdFromColumn(const ColumnDefinition &col, idx_t &column_id,
	                                                     optional_ptr<ClientContext> context, bool add_column = false,
	                                                     const Value &initial_default = Value());
	static unique_ptr<DuckLakeFieldId> FieldIdFromType(const Identifier &name, const LogicalType &type,
	                                                   optional_ptr<const ParsedExpression> default_expr,
	                                                   idx_t &column_id, optional_ptr<ClientContext> context,
	                                                   bool add_column, const Value &initial_default = Value());
	static unique_ptr<DuckLakeFieldId> Rename(const DuckLakeFieldId &field_id, const Identifier &new_name);
	static unique_ptr<DuckLakeFieldId> SetDefault(const DuckLakeFieldId &field_id,
	                                              optional_ptr<const ParsedExpression> default_expr);
	unique_ptr<DuckLakeFieldId> AddField(const vector<Identifier> &column_path, unique_ptr<DuckLakeFieldId> new_child,
	                                     idx_t depth = 1) const;
	unique_ptr<DuckLakeFieldId> RemoveField(const vector<Identifier> &column_path, idx_t depth = 1) const;
	unique_ptr<DuckLakeFieldId> RenameField(const vector<Identifier> &column_path, const Identifier &new_name,
	                                        idx_t depth = 1) const;

private:
	DuckLakeColumnData column_data;
	Identifier name;
	LogicalType type;
	vector<unique_ptr<DuckLakeFieldId>> children;
	identifier_map_t<idx_t> child_map;
	optional_ptr<DuckLakeFieldId> parent;
};

//! The nested type with the names and types of the given children
LogicalType GetNewNestedType(const LogicalType &type, const vector<unique_ptr<DuckLakeFieldId>> &new_children);

class DuckLakeFieldData {
public:
	DuckLakeFieldData() = default;
	// disable copy constructors
	DuckLakeFieldData(const DuckLakeFieldData &other) = delete;
	DuckLakeFieldData &operator=(const DuckLakeFieldData &) = delete;
	//! enable move constructors
	DuckLakeFieldData(DuckLakeFieldData &&other) noexcept = default;
	DuckLakeFieldData &operator=(DuckLakeFieldData &&) noexcept = default;

public:
	void Add(unique_ptr<DuckLakeFieldId> field_info);
	const DuckLakeFieldId &GetByRootIndex(PhysicalIndex id) const;
	optional_ptr<const DuckLakeFieldId> GetByFieldIndex(FieldIndex id) const;
	optional_ptr<const DuckLakeFieldId> GetByNames(PhysicalIndex id, const vector<Identifier> &column_names,
	                                               optional_ptr<optional_idx> name_offset = nullptr) const;
	idx_t GetColumnCount() const {
		return field_ids.size();
	}
	const vector<unique_ptr<DuckLakeFieldId>> &GetFieldIds() const {
		return field_ids;
	}
	//! Whether both have the same fields with the same types, only the names of the columns and the defaults can differ
	bool HasSameFields(const DuckLakeFieldData &other) const;
	//! The topmost fields that the previous version does not have
	set<FieldIndex> GetNewFields(const DuckLakeFieldData &previous) const;
	//! The statistics of count rows that were written before the given fields were added, also of the columns in
	//! skip_stats_columns. With a context, they are inlined rows of the transaction that added the fields
	map<FieldIndex, DuckLakeColumnStats> GetMissingFieldStats(const set<FieldIndex> &added_fields, idx_t count,
	                                                          optional_ptr<ClientContext> context = nullptr) const;

	static shared_ptr<DuckLakeFieldData> FromColumns(const ColumnList &columns, ClientContext &context);
	static shared_ptr<DuckLakeFieldData> FromColumns(const ColumnList &columns, idx_t &column_id,
	                                                 ClientContext &context,
	                                                 const vector<Value> &initial_defaults = vector<Value>());
	static shared_ptr<DuckLakeFieldData> RenameColumn(const DuckLakeFieldData &field_data, FieldIndex rename_index,
	                                                  const Identifier &new_name);
	static shared_ptr<DuckLakeFieldData> DropColumn(const DuckLakeFieldData &field_data, FieldIndex drop_index);
	static shared_ptr<DuckLakeFieldData> AddColumn(const DuckLakeFieldData &field_data, const ColumnDefinition &new_col,
	                                               idx_t &next_column_id, ClientContext &context,
	                                               const Value &initial_default = Value());
	static shared_ptr<DuckLakeFieldData> SetDefault(const DuckLakeFieldData &field_data, FieldIndex field_index,
	                                                const ColumnDefinition &new_col, ClientContext &context,
	                                                bool add_column);
	static shared_ptr<DuckLakeFieldData> ReplaceRootField(const DuckLakeFieldData &field_data, PhysicalIndex root_index,
	                                                      unique_ptr<DuckLakeFieldId> new_field);

private:
	vector<unique_ptr<DuckLakeFieldId>> field_ids;
	map<FieldIndex, const_reference<DuckLakeFieldId>> field_references;
};

} // namespace duckdb
