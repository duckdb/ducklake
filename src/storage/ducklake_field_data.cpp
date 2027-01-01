#include "storage/ducklake_field_data.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_stats.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception/catalog_exception.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

void DuckLakeFieldData::Add(unique_ptr<DuckLakeFieldId> field_info) {
	// add field references' to the map
	vector<const_reference<DuckLakeFieldId>> active_fields {*field_info};
	for (idx_t i = 0; i < active_fields.size(); i++) {
		auto &current_field = active_fields[i].get();
		for (auto &child_field : current_field.Children()) {
			active_fields.push_back(const_reference<DuckLakeFieldId>(*child_field));
		}
		field_references.insert(
		    make_pair(current_field.GetFieldIndex(), const_reference<DuckLakeFieldId>(current_field)));
	}

	field_ids.push_back(std::move(field_info));
}

DuckLakeFieldId::DuckLakeFieldId(DuckLakeColumnData column_data_p, Identifier name_p, LogicalType type_p)
    : column_data(std::move(column_data_p)), name(std::move(name_p)), type(std::move(type_p)) {
}

DuckLakeFieldId::DuckLakeFieldId(DuckLakeColumnData column_data_p, Identifier name_p, LogicalType type_p,
                                 vector<unique_ptr<DuckLakeFieldId>> children_p)
    : column_data(std::move(column_data_p)), name(std::move(name_p)), type(std::move(type_p)),
      children(std::move(children_p)) {
	for (idx_t child_idx = 0; child_idx < children.size(); ++child_idx) {
		auto &child = children[child_idx];
		auto entry = child_map.find(child->name);
		if (entry != child_map.end()) {
			throw InvalidInputException("Duplicate child name %s found in column %s", child->name, name);
		}
		child->parent = this;
		child_map.insert(make_pair(child->name, child_idx));
	}
}

static unique_ptr<ParsedExpression> ExtractDefaultExpression(optional_ptr<const ParsedExpression> default_expr,
                                                             const LogicalType &type) {
	if (!default_expr) {
		return ConstantExpression::FromValue(Value(type));
	}
	if (default_expr->HasSubquery()) {
		throw NotImplementedException("Expressions with subqueries are not yet supported as default expressions");
	}
	if (default_expr->IsWindow()) {
		throw NotImplementedException("Expressions with window functions are not yet supported as default expressions");
	}
	return default_expr->Copy();
}

static NotImplementedException NonLiteralAddColumnDefault() {
	return NotImplementedException("We cannot add a column with a non-literal default value. Add the column and "
	                               "then explicitly set the default for new values using \"ALTER ... SET DEFAULT\"");
}

static void VerifyDefaultType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::MAP: {
		auto type_id = type.id() == LogicalTypeId::ARRAY ? LogicalTypeId::LIST : type.id();
		throw NotImplementedException("Default value for %s type not supported", EnumUtil::ToString(type_id));
	}
	default:
		break;
	}
}

static Value ExtractInitialValue(optional_ptr<const ParsedExpression> initial_expr, const LogicalType &type,
                                 optional_ptr<ClientContext> context, bool add_column, const Value &initial_default) {
	if (!initial_default.IsNull()) {
		return initial_default;
	}
	if (!initial_expr) {
		return Value(type);
	}
	Value literal_value;
	if (!DuckLakeUtil::TryGetLiteralValue(*initial_expr, literal_value, context)) {
		if (!add_column) {
			return Value(type);
		}
		throw NonLiteralAddColumnDefault();
	}
	// the rows that exist get the value the session reads, as the rows inserted later do
	return context ? literal_value.CastAs(*context, type) : literal_value.DefaultCastAs(type);
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::FieldIdFromType(const Identifier &name, const LogicalType &type,
                                                             optional_ptr<const ParsedExpression> default_expr,
                                                             idx_t &column_id, optional_ptr<ClientContext> context,
                                                             bool add_column, const Value &initial_default) {
	DuckLakeColumnData column_data;
	column_data.id = FieldIndex(column_id++);
	vector<unique_ptr<DuckLakeFieldId>> field_children;
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
	case LogicalTypeId::MAP:
		if (default_expr) {
			VerifyDefaultType(type);
		}
		for (auto &child : LogicalType::GetNamedChildTypes(type)) {
			field_children.push_back(
			    FieldIdFromType(child.first, child.second, nullptr, column_id, context, add_column));
		}
		break;
	default:
		break;
	}
	column_data.initial_default = ExtractInitialValue(default_expr, type, context, add_column, initial_default);
	if (default_expr) {
		column_data.default_value = default_expr->Copy();
	}

	return make_uniq<DuckLakeFieldId>(std::move(column_data), name, type, std::move(field_children));
}

unique_ptr<ParsedExpression> DuckLakeFieldId::GetDefault() const {
	if (column_data.default_value) {
		return column_data.default_value->Copy();
	}
	return nullptr;
}

unique_ptr<ParsedExpression> DuckLakeFieldId::GetInitialDefault() const {
	if (column_data.initial_default.IsNull()) {
		return ConstantExpression::FromValue(Value(type));
	}
	return ConstantExpression::FromValue(column_data.initial_default);
}

Value DuckLakeFieldId::GetInlinedDefault(ClientContext &context) const {
	auto &zoneless_default = column_data.zoneless_default;
	auto &value = zoneless_default.IsNull() ? column_data.initial_default : zoneless_default;
	// a NULL can have the type from before the children of the field were renamed
	return value.IsNull() ? Value(type) : value.CastAs(context, type);
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::FieldIdFromColumn(const ColumnDefinition &col, idx_t &column_id,
                                                               optional_ptr<ClientContext> context, bool add_column,
                                                               const Value &initial_default) {
	auto default_val = col.HasDefaultValue() ? optional_ptr<const ParsedExpression>(col.DefaultValue()) : nullptr;
	return DuckLakeFieldId::FieldIdFromType(col.Name(), col.Type(), default_val, column_id, context, add_column,
	                                        initial_default);
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::FromColumns(const ColumnList &columns, ClientContext &context) {
	// generate field ids based on the column ids
	idx_t column_id = 1;
	return FromColumns(columns, column_id, context);
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::FromColumns(const ColumnList &columns, idx_t &column_id,
                                                             ClientContext &context,
                                                             const vector<Value> &initial_defaults) {
	auto field_data = make_shared_ptr<DuckLakeFieldData>();
	for (auto &col : columns.Logical()) {
		const auto &initial_default = initial_defaults.empty() ? Value() : initial_defaults[col.Logical().index];
		auto field_id = DuckLakeFieldId::FieldIdFromColumn(col, column_id, context, false, initial_default);
		field_data->Add(std::move(field_id));
	}
	return field_data;
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::Copy() const {
	vector<unique_ptr<DuckLakeFieldId>> new_children;
	for (auto &child : children) {
		new_children.push_back(child->Copy());
	}
	return make_uniq<DuckLakeFieldId>(column_data.Copy(), name, type, std::move(new_children));
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::Rename(const DuckLakeFieldId &field_id, const Identifier &new_name) {
	auto result = field_id.Copy();
	result->name = new_name;
	return result;
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::SetDefault(const DuckLakeFieldId &field_id,
                                                        optional_ptr<const ParsedExpression> default_expr) {
	auto result = field_id.Copy();
	result->column_data.default_value = ExtractDefaultExpression(default_expr, field_id.Type());
	return result;
}

LogicalType GetNewNestedType(const LogicalType &type, const vector<unique_ptr<DuckLakeFieldId>> &new_children) {
	child_list_t<LogicalType> child_types;
	for (auto &child : new_children) {
		child_types.emplace_back(child->Name(), child->Type());
	}
	return LogicalType::ConstructNestedType(type, std::move(child_types));
}

template <class FUNC>
static unique_ptr<DuckLakeFieldId> ReplaceChild(const DuckLakeFieldId &field_id, const Identifier &child_name,
                                                const char *function_name, FUNC &&transform) {
	vector<unique_ptr<DuckLakeFieldId>> new_children;
	bool found = false;
	for (auto &child : field_id.Children()) {
		if (found || child->Name() != child_name) {
			new_children.push_back(child->Copy());
			continue;
		}
		found = true;
		auto new_child = transform(*child);
		if (new_child) {
			new_children.push_back(std::move(new_child));
		}
	}
	if (!found) {
		throw InternalException("DuckLakeFieldId::%s - child not found in struct path", function_name);
	}
	auto new_type = GetNewNestedType(field_id.Type(), new_children);
	return make_uniq<DuckLakeFieldId>(field_id.GetColumnData().Copy(), field_id.Name(), std::move(new_type),
	                                  std::move(new_children));
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::AddField(const vector<Identifier> &column_path,
                                                      unique_ptr<DuckLakeFieldId> new_child, idx_t depth) const {
	if (depth < column_path.size()) {
		return ReplaceChild(*this, column_path[depth], "AddField", [&](const DuckLakeFieldId &child) {
			return child.AddField(column_path, std::move(new_child), depth + 1);
		});
	}
	vector<unique_ptr<DuckLakeFieldId>> new_children;
	for (auto &child : children) {
		new_children.push_back(child->Copy());
	}
	new_children.push_back(std::move(new_child));
	auto new_type = GetNewNestedType(type, new_children);
	return make_uniq<DuckLakeFieldId>(column_data.Copy(), Name(), std::move(new_type), std::move(new_children));
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::RemoveField(const vector<Identifier> &column_path, idx_t depth) const {
	auto remove_child = [&](const DuckLakeFieldId &child) -> unique_ptr<DuckLakeFieldId> {
		if (depth + 1 >= column_path.size()) {
			// a map keeps its key and value and a list its element
			if (type.id() != LogicalTypeId::STRUCT) {
				throw CatalogException("Cannot drop field %s from column %s - it's not a struct", column_path.back(),
				                       column_path.front());
			}
			if (children.size() == 1) {
				throw CatalogException("Cannot drop field %s from column %s - it is the last field of the struct",
				                       column_path.back(), column_path.front());
			}
			return nullptr;
		}
		return child.RemoveField(column_path, depth + 1);
	};
	return ReplaceChild(*this, column_path[depth], "RemoveField", remove_child);
}

unique_ptr<DuckLakeFieldId> DuckLakeFieldId::RenameField(const vector<Identifier> &column_path,
                                                         const Identifier &new_name, idx_t depth) const {
	return ReplaceChild(*this, column_path[depth], "RenameField", [&](const DuckLakeFieldId &child) {
		if (depth + 1 >= column_path.size()) {
			return Rename(child, new_name);
		}
		return child.RenameField(column_path, new_name, depth + 1);
	});
}

template <class FUNC>
static shared_ptr<DuckLakeFieldData> RebuildRootFields(const DuckLakeFieldData &field_data, FieldIndex field_index,
                                                       FUNC &&transform) {
	auto result = make_shared_ptr<DuckLakeFieldData>();
	for (auto &existing_id : field_data.GetFieldIds()) {
		if (existing_id->GetFieldIndex() != field_index) {
			result->Add(existing_id->Copy());
			continue;
		}
		auto field_id = transform(*existing_id);
		if (field_id) {
			result->Add(std::move(field_id));
		}
	}
	return result;
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::RenameColumn(const DuckLakeFieldData &field_data,
                                                              FieldIndex rename_index, const Identifier &new_name) {
	return RebuildRootFields(field_data, rename_index, [&](const DuckLakeFieldId &field_id) {
		return DuckLakeFieldId::Rename(field_id, new_name);
	});
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::AddColumn(const DuckLakeFieldData &field_data,
                                                           const ColumnDefinition &new_col, idx_t &next_column_id,
                                                           ClientContext &context, const Value &initial_default) {
	auto result = make_shared_ptr<DuckLakeFieldData>();
	for (auto &existing_id : field_data.field_ids) {
		result->Add(existing_id->Copy());
	}
	auto field_id = DuckLakeFieldId::FieldIdFromColumn(new_col, next_column_id, context, true, initial_default);
	result->Add(std::move(field_id));
	return result;
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::DropColumn(const DuckLakeFieldData &field_data,
                                                            FieldIndex drop_index) {
	return RebuildRootFields(field_data, drop_index,
	                         [](const DuckLakeFieldId &) { return unique_ptr<DuckLakeFieldId>(); });
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::ReplaceRootField(const DuckLakeFieldData &field_data,
                                                                  PhysicalIndex root_index,
                                                                  unique_ptr<DuckLakeFieldId> new_field) {
	auto field_index = field_data.GetByRootIndex(root_index).GetFieldIndex();
	return RebuildRootFields(field_data, field_index, [&](const DuckLakeFieldId &) { return std::move(new_field); });
}

shared_ptr<DuckLakeFieldData> DuckLakeFieldData::SetDefault(const DuckLakeFieldData &field_data, FieldIndex field_index,
                                                            const ColumnDefinition &new_col, ClientContext &context,
                                                            bool add_column) {
	auto new_default =
	    new_col.HasDefaultValue() ? optional_ptr<const ParsedExpression>(new_col.DefaultValue()) : nullptr;
	if (new_default) {
		VerifyDefaultType(new_col.Type());
		Value literal_value;
		if (add_column && !DuckLakeUtil::TryGetLiteralValue(*new_default, literal_value, context)) {
			throw NonLiteralAddColumnDefault();
		}
	}
	return RebuildRootFields(field_data, field_index, [&](const DuckLakeFieldId &field_id) {
		return DuckLakeFieldId::SetDefault(field_id, new_default);
	});
}

const DuckLakeFieldId &DuckLakeFieldData::GetByRootIndex(PhysicalIndex id) const {
	return *field_ids[id.index];
}

optional_ptr<const DuckLakeFieldId> DuckLakeFieldData::GetByFieldIndex(FieldIndex id) const {
	auto entry = field_references.find(id);
	if (entry == field_references.end()) {
		return nullptr;
	}
	return entry->second.get();
}

optional_ptr<const DuckLakeFieldId> DuckLakeFieldId::GetChildByName(const Identifier &child_name) const {
	auto entry = child_map.find(child_name);
	if (entry == child_map.end()) {
		return nullptr;
	}
	return *children[entry->second];
}

const DuckLakeFieldId &DuckLakeFieldId::GetChildByIndex(idx_t index) const {
	return *children[index];
}

static bool SameFields(const vector<unique_ptr<DuckLakeFieldId>> &fields,
                       const vector<unique_ptr<DuckLakeFieldId>> &other_fields) {
	if (fields.size() != other_fields.size()) {
		return false;
	}
	for (idx_t i = 0; i < fields.size(); i++) {
		if (!fields[i]->HasSameFields(*other_fields[i])) {
			return false;
		}
	}
	return true;
}

bool DuckLakeFieldId::HasSameFields(const DuckLakeFieldId &other) const {
	return GetFieldIndex() == other.GetFieldIndex() && type == other.type && SameFields(children, other.children);
}

bool DuckLakeFieldData::HasSameFields(const DuckLakeFieldData &other) const {
	return SameFields(field_ids, other.field_ids);
}

static void CollectNewFields(const DuckLakeFieldId &field_id, const DuckLakeFieldData &previous,
                             set<FieldIndex> &result) {
	if (!previous.GetByFieldIndex(field_id.GetFieldIndex())) {
		result.insert(field_id.GetFieldIndex());
		return;
	}
	for (auto &child : field_id.Children()) {
		CollectNewFields(*child, previous, result);
	}
}

set<FieldIndex> DuckLakeFieldData::GetNewFields(const DuckLakeFieldData &previous) const {
	set<FieldIndex> result;
	for (auto &field_id : field_ids) {
		CollectNewFields(*field_id, previous, result);
	}
	return result;
}

static void CollectMissingFieldStats(const DuckLakeFieldId &field_id, bool top_level, bool repeated,
                                     const set<FieldIndex> &added_fields, idx_t count,
                                     optional_ptr<ClientContext> context,
                                     map<FieldIndex, DuckLakeColumnStats> &result) {
	if (!added_fields.count(field_id.GetFieldIndex())) {
		// the elements of a list, array or map do not have one value per row
		bool child_repeated = repeated || field_id.Type().id() != LogicalTypeId::STRUCT;
		for (auto &child : field_id.Children()) {
			CollectMissingFieldStats(*child, false, child_repeated, added_fields, count, context, result);
		}
		return;
	}
	auto initial_default = context ? field_id.GetInlinedDefault(*context) : field_id.GetColumnData().initial_default;
	if (top_level && !initial_default.IsNull() && !DuckLakeColumnStats(field_id.Type()).extra_stats) {
		// every older row reads the default of an added column
		result.emplace(field_id.GetFieldIndex(),
		               DuckLakeColumnStats::FromConstant(field_id.Type(), initial_default, count));
		return;
	}
	// older rows read NULL, or a default whose statistics are left unknown
	vector<DuckLakeMissingField> missing_fields;
	DuckLakeMissingField::Collect(field_id, initial_default.IsNull(), repeated, missing_fields);
	for (auto &missing : missing_fields) {
		missing.AddStats(count, result);
	}
}

map<FieldIndex, DuckLakeColumnStats>
DuckLakeFieldData::GetMissingFieldStats(const set<FieldIndex> &added_fields, idx_t count,
                                        optional_ptr<ClientContext> context) const {
	map<FieldIndex, DuckLakeColumnStats> result;
	for (auto &field_id : field_ids) {
		CollectMissingFieldStats(*field_id, true, false, added_fields, count, context, result);
	}
	return result;
}

optional_ptr<const DuckLakeFieldId> DuckLakeFieldData::GetByNames(PhysicalIndex id,
                                                                  const vector<Identifier> &column_names,
                                                                  optional_ptr<optional_idx> name_offset) const {
	const_reference<DuckLakeFieldId> result = GetByRootIndex(id);
	for (idx_t i = 1; i <= column_names.size(); ++i) {
		if (result.get().Type().id() == LogicalTypeId::VARIANT) {
			if (name_offset) {
				*name_offset = i;
				return result.get();
			}
			throw InvalidInputException(
			    "Column path %s points to child of variant column %s - but no name_offset is provided",
			    StringUtil::Join(IdentifiersToStrings(column_names), "."), result.get().Name());
		}
		if (i >= column_names.size()) {
			break;
		}
		auto &current = result.get();
		auto next_child = current.GetChildByName(column_names[i]);
		if (!next_child) {
			return nullptr;
		}
		result = *next_child;
	}
	return result.get();
}

} // namespace duckdb
