#include "storage/ducklake_inlined_data.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "storage/ducklake_field_data.hpp"

#include <algorithm>
#include <numeric>

namespace duckdb {

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::CreateCollection(ClientContext &context,
                                                                       vector<LogicalType> types) {
	// the buffer manager of the context ends with its connection
	return make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(*context.db), std::move(types));
}

idx_t DuckLakeInlinedData::Count() const {
	if (data) {
		return data->Count();
	}
	return external_row_count;
}

bool DuckLakeInlinedData::HasPreservedRowIds() const {
	return !row_ids.empty();
}

int64_t DuckLakeInlinedData::GetOutputRowId(idx_t position) const {
	if (HasPreservedRowIds()) {
		return row_ids[position];
	}
	return NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START + position);
}

void DuckLakeInlinedData::MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count) {
	if (!new_data.HasPreservedRowIds() && !HasPreservedRowIds()) {
		return;
	}
	if (!HasPreservedRowIds()) {
		// if the existing data doesnt have preserved row ids, we assign them sequentially from
		// transaction local id
		idx_t existing_count = data->Count() - new_data_count;
		row_ids.reserve(existing_count + new_data.row_ids.size());
		row_ids.resize(existing_count);
		std::iota(row_ids.begin(), row_ids.end(),
		          NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START));
	}
	if (new_data.HasPreservedRowIds()) {
		// if this is already preserved we can just insert it
		row_ids.insert(row_ids.end(), new_data.row_ids.begin(), new_data.row_ids.end());
	} else {
		// new data doesnt preserve row_ids, we need to use the TRANSACTION_LOCAL_ROW_ID_START
		int64_t next_id = NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START);
		if (!row_ids.empty()) {
			// we only use max_id if it's guaranteed to be transactional (over next_id)
			auto max_id = *std::max_element(row_ids.begin(), row_ids.end());
			if (max_id >= next_id) {
				next_id = max_id + 1;
			}
		}
		auto new_start = row_ids.size();
		row_ids.resize(new_start + new_data_count);
		std::iota(row_ids.begin() + NumericCast<int64_t>(new_start), row_ids.end(), next_id);
	}
}

//! The value of a field in rows that were written before the field existed
static Value MissingFieldValue(const DuckLakeFieldId &field) {
	return field.GetColumnData().initial_default.DefaultCastAs(field.Type());
}

//! Collects the arguments of remap_struct, which are the old names of the children of a nested field and the values of
//! its new children, as the column mapper does for a data file
static void MapChildren(const DuckLakeFieldData &old_fields, const DuckLakeFieldId &field, child_list_t<Value> &mapping,
                        child_list_t<Value> &defaults) {
	for (auto &child : field.Children()) {
		// remap_struct has its own name for the element of a list
		auto name = field.Type().id() == LogicalTypeId::LIST ? Identifier("list") : child->Name();
		auto old_child = old_fields.GetByFieldIndex(child->GetFieldIndex());
		if (!old_child) {
			defaults.emplace_back(name, MissingFieldValue(*child));
			continue;
		}
		Value old_name(old_child->Name().GetIdentifierName());
		if (!child->HasChildren()) {
			mapping.emplace_back(name, std::move(old_name));
			continue;
		}
		child_list_t<Value> child_mapping;
		child_list_t<Value> child_defaults;
		MapChildren(old_fields, *child, child_mapping, child_defaults);
		mapping.emplace_back(name, Value::TUPLE({std::move(old_name), Value::STRUCT(std::move(child_mapping))}));
		if (!child_defaults.empty()) {
			defaults.emplace_back(name, Value::STRUCT(std::move(child_defaults)));
		}
	}
}

void DuckLakeInlinedData::EvolveTo(ClientContext &context, shared_ptr<const DuckLakeFieldData> new_fields) {
	if (fields->HasSameFields(*new_fields)) {
		return;
	}
	map<FieldIndex, idx_t> old_columns;
	for (auto &old_field : fields->GetFieldIds()) {
		old_columns.emplace(old_field->GetFieldIndex(), old_columns.size());
	}
	vector<LogicalType> new_types;
	vector<unique_ptr<Expression>> expressions;
	for (auto &field : new_fields->GetFieldIds()) {
		auto &type = field->Type();
		new_types.push_back(type);
		auto entry = old_columns.find(field->GetFieldIndex());
		if (entry == old_columns.end()) {
			expressions.push_back(make_uniq<BoundConstantExpression>(MissingFieldValue(*field)));
			continue;
		}
		auto old_column = entry->second;
		unique_ptr<Expression> expr = make_uniq<BoundReferenceExpression>(data->Types()[old_column], old_column);
		if (!field->HasChildren() || field->HasSameFields(fields->GetByRootIndex(PhysicalIndex(old_column)))) {
			expressions.push_back(BoundCastExpression::AddCastToType(context, std::move(expr), type));
			continue;
		}
		child_list_t<Value> mapping;
		child_list_t<Value> defaults;
		MapChildren(*fields, *field, mapping, defaults);
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(std::move(expr));
		arguments.push_back(make_uniq<BoundConstantExpression>(Value(type)));
		arguments.push_back(make_uniq<BoundConstantExpression>(Value::STRUCT(std::move(mapping))));
		arguments.push_back(make_uniq<BoundConstantExpression>(Value::STRUCT(std::move(defaults))));
		// a commit has no active transaction to look the function up in the catalog
		FunctionBinder binder(context);
		expressions.push_back(binder.BindScalarFunction(RemapStructFun::GetFunction(), std::move(arguments)));
	}
	auto new_data = CreateCollection(context, new_types);
	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);
	ExpressionExecutor executor(context, expressions);
	DataChunk new_chunk;
	new_chunk.Initialize(context, new_types);
	for (auto &chunk : data->Chunks()) {
		new_chunk.Reset();
		executor.Execute(chunk, new_chunk);
		new_data->Append(append_state, new_chunk);
	}
	for (auto entry = column_stats.begin(); entry != column_stats.end();) {
		auto old_field = fields->GetByFieldIndex(entry->first);
		auto field = new_fields->GetByFieldIndex(entry->first);
		if (!old_field || !field) {
			entry = column_stats.erase(entry);
			continue;
		}
		if (old_field->Type().id() == LogicalTypeId::FLOAT && field->Type().id() == LogicalTypeId::DOUBLE) {
			// the rows are FLOAT values, so a bound is read as one even when it was written for INTEGER rows
			entry->second.type = LogicalType::DOUBLE;
			entry->second.CastBoundsFrom(LogicalType::FLOAT);
		}
		entry++;
	}
	// a field that is added below a column without statistics reads NULL, which has no bounds to skip
	auto added_stats = new_fields->GetAddedFieldStats(new_fields->GetNewFields(*fields), data->Count());
	column_stats.insert(added_stats.begin(), added_stats.end());
	data = std::move(new_data);
	fields = std::move(new_fields);
}

} // namespace duckdb
