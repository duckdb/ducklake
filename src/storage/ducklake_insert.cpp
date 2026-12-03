#include "storage/ducklake_catalog.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/encryption_functions.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_field_data.hpp"
#include "storage/ducklake_insert.hpp"
#include "duckdb/main/query_result.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "common/parquet_file_scanner.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_inline_data.hpp"
#include "storage/ducklake_geo_stats.hpp"
#include "common/ducklake_types.hpp"
#include "functions/ducklake_compaction_functions.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/bind_helpers.hpp"
#include "duckdb/execution/column_binding_resolver.hpp"
#include "duckdb/execution/operator/persistent/copy_batch_slicer.hpp"
#include "duckdb/execution/operator/join/physical_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "storage/ducklake_variant_stats.hpp"

namespace duckdb {

//! The partition id that data files written under this spec carry (invalid when the table is not partitioned)
static optional_idx GetPartitionId(optional_ptr<DuckLakePartition> partition_data) {
	optional_idx result;
	if (partition_data && !partition_data->fields.empty()) {
		result = partition_data->partition_id;
	}
	return result;
}

DuckLakeInsert::DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, DuckLakeTableEntry &table,
                               optional_idx partition_id_p, string encryption_key_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(&table), schema(nullptr),
      partition_id(partition_id_p), encryption_key(std::move(encryption_key_p)) {
}

DuckLakeInsert::DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
                               SchemaCatalogEntry &schema, unique_ptr<BoundCreateTableInfo> info, string table_uuid_p,
                               string table_data_path_p, unique_ptr<DuckLakePartition> ctas_partition_data_p,
                               unique_ptr<DuckLakeSort> ctas_sort_data_p, map<string, string> ctas_table_options_p,
                               string encryption_key_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(nullptr), schema(&schema),
      info(std::move(info)), table_uuid(std::move(table_uuid_p)), table_data_path(std::move(table_data_path_p)),
      ctas_partition_data(std::move(ctas_partition_data_p)), ctas_sort_data(std::move(ctas_sort_data_p)),
      ctas_table_options(std::move(ctas_table_options_p)), partition_id(GetPartitionId(ctas_partition_data)),
      encryption_key(std::move(encryption_key_p)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
DuckLakeInsertGlobalState::DuckLakeInsertGlobalState(DuckLakeTableEntry &table)
    : table(table), total_insert_count(0), not_null_fields(table.GetNotNullFields()) {
}

unique_ptr<GlobalSinkState> DuckLakeInsert::GetGlobalSinkState(ClientContext &context) const {
	optional_ptr<DuckLakeTableEntry> table_ptr;
	if (info) {
		// CTAS: materialize the table entry, cloning the prebuilt spec so the operator's copy survives re-execution.
		auto partition_clone = ctas_partition_data ? make_uniq<DuckLakePartition>(*ctas_partition_data) : nullptr;
		auto sort_clone = ctas_sort_data ? make_uniq<DuckLakeSort>(*ctas_sort_data) : nullptr;

		auto &catalog = schema->catalog;
		auto &ducklake_schema = schema.get_mutable()->Cast<DuckLakeSchemaEntry>();
		auto transaction = catalog.GetCatalogTransaction(context);
		auto created =
		    ducklake_schema.CreateTableExtended(transaction, *info, table_uuid, table_data_path,
		                                        std::move(partition_clone), std::move(sort_clone), ctas_table_options);
		table_ptr = &created->Cast<DuckLakeTableEntry>();
	} else {
		// INSERT INTO
		table_ptr = table;
	}
	return make_uniq<DuckLakeInsertGlobalState>(*table_ptr);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
DuckLakeColumnStats DuckLakeInsert::ParseColumnStats(const LogicalType &type, const vector<Value> &col_stats) {
	DuckLakeColumnStats column_stats(type);
	for (idx_t stats_idx = 0; stats_idx < col_stats.size(); stats_idx++) {
		auto &stats_children = StructValue::GetChildren(col_stats[stats_idx]);
		auto &stats_name = StringValue::Get(stats_children[0]);
		if (stats_name == "min") {
			D_ASSERT(!column_stats.has_min);
			column_stats.min = StringValue::Get(stats_children[1]);
			column_stats.has_min = true;
		} else if (stats_name == "max") {
			D_ASSERT(!column_stats.has_max);
			column_stats.max = StringValue::Get(stats_children[1]);
			column_stats.has_max = true;
		} else if (stats_name == "null_count") {
			D_ASSERT(!column_stats.has_null_count);
			column_stats.has_null_count = true;
			column_stats.null_count = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "num_values") {
			D_ASSERT(!column_stats.has_num_values);
			column_stats.has_num_values = true;
			column_stats.num_values = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "column_size_bytes") {
			column_stats.column_size_bytes = StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
		} else if (stats_name == "has_nan") {
			column_stats.has_contains_nan = true;
			column_stats.contains_nan = StringValue::Get(stats_children[1]) == "true";
		} else if (stats_name == "min_is_exact") {
			column_stats.min_is_exact = StringValue::Get(stats_children[1]) == "true";
		} else if (stats_name == "max_is_exact") {
			column_stats.max_is_exact = StringValue::Get(stats_children[1]) == "true";
		} else if (stats_name == "nan_count") {
			// NaN count of floating point columns; contains_nan is already set from has_nan
			continue;
		} else if (column_stats.extra_stats && column_stats.extra_stats->ParseStats(stats_name, stats_children)) {
			// handled by extra stats
			continue;
		} else {
			throw NotImplementedException("Unsupported stats type \"%s\" in DuckLakeInsert::Sink()", stats_name);
		}
	}
	return column_stats;
}

static bool IsLeafColumnStats(const vector<Value> &col_stats) {
	// only leaf columns report a size
	for (auto &stat : col_stats) {
		if (StringValue::Get(StructValue::GetChildren(stat)[0]) == "column_size_bytes") {
			return true;
		}
	}
	return false;
}

void DuckLakeInsert::AddWrittenFiles(DuckLakeInsertGlobalState &global_state, DataChunk &chunk,
                                     const string &encryption_key, optional_idx partition_id, bool set_snapshot_id) {
	auto skipped_fields = global_state.table.GetSkippedStatsFields();
	auto &field_data = global_state.table.GetFieldData();
	auto snapshot_id_name = InternalColumnName(field_data, "_ducklake_internal_snapshot_id");
	auto row_id_name = InternalColumnName(field_data, "_ducklake_internal_row_id");
	for (idx_t r = 0; r < chunk.size(); r++) {
		DuckLakeDataFile data_file;
		data_file.file_name = chunk.GetValue(0, r).GetValue<string>();
		data_file.row_count = chunk.GetValue(1, r).GetValue<idx_t>();
		data_file.file_size_bytes = chunk.GetValue(2, r).GetValue<idx_t>();
		data_file.footer_size = chunk.GetValue(3, r).GetValue<idx_t>();
		if (chunk.ColumnCount() > 6) {
			auto extra_info = chunk.GetValue(6, r);
			if (!extra_info.IsNull()) {
				for (auto &extra_entry : MapValue::GetChildren(extra_info)) {
					auto &entry_children = StructValue::GetChildren(extra_entry);
					if (StringValue::Get(entry_children[0]) == "row_group_count" && !entry_children[1].IsNull()) {
						data_file.row_group_count =
						    entry_children[1].DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
					}
				}
			}
		}
		data_file.encryption_key = encryption_key;
		if (partition_id.IsValid()) {
			data_file.partition_id = partition_id.GetIndex();
		}

		// extract the column stats
		auto column_stats = chunk.GetValue(4, r);
		auto &map_children = MapValue::GetChildren(column_stats);
		auto &table = global_state.table;
		map<FieldIndex, PartialVariantStats> variant_stats;
		for (idx_t col_idx = 0; col_idx < map_children.size(); col_idx++) {
			auto &struct_children = StructValue::GetChildren(map_children[col_idx]);
			auto &col_name = StringValue::Get(struct_children[0]);
			auto &col_stats = MapValue::GetChildren(struct_children[1]);
			if (!IsLeafColumnStats(col_stats)) {
				continue;
			}
			auto column_names = DuckLakeUtil::ParseQuotedList(col_name, '.');
			if (column_names.size() == 1 && column_names[0] == snapshot_id_name) {
				if (set_snapshot_id) {
					// set start snapshot id based on the minimum written to the file
					auto snapshot_stats = ParseColumnStats(LogicalType::UBIGINT, col_stats);
					if (snapshot_stats.has_min) {
						data_file.begin_snapshot = StringUtil::ToUnsigned(snapshot_stats.min);
					}
					if (snapshot_stats.has_max) {
						data_file.max_partial_file_snapshot = StringUtil::ToUnsigned(snapshot_stats.max);
					}
				}
				continue;
			}
			if (column_names.size() == 1 && column_names[0] == row_id_name) {
				if (set_snapshot_id) {
					// extract the min row_id so flushed files preserve the original row_id_start
					auto row_id_stats = ParseColumnStats(LogicalType::BIGINT, col_stats);
					if (row_id_stats.has_min) {
						data_file.flush_row_id_start = StringUtil::ToUnsigned(row_id_stats.min);
					}
				}
				continue;
			}

			optional_idx name_offset;
			auto &field_id = table.GetFieldId(StringsToIdentifiers(column_names), &name_offset);
			if (name_offset.IsValid()) {
				if (field_id.Type().id() != LogicalTypeId::VARIANT) {
					throw InternalException("name_offset can only be set for variant columns");
				}
				// variant stats are constructed iteratively as they are provided per-field
				auto entry = variant_stats.find(field_id.GetFieldIndex());
				if (entry == variant_stats.end()) {
					// insert empty stats for variants if this is the first stats we encounter for variants
					auto insert_entry =
					    variant_stats.insert(make_pair(field_id.GetFieldIndex(), PartialVariantStats()));
					entry = insert_entry.first;
				}
				entry->second.ParseVariantStats(column_names, name_offset.GetIndex(), col_stats);
				continue;
			}
			if (field_id.Type().id() == LogicalTypeId::VARIANT) {
				throw InvalidInputException("Top-level variant cannot have stats");
			}
			auto column_stats = ParseColumnStats(field_id.Type(), col_stats);
			if (data_file.row_count > 0 && column_stats.has_num_values && column_stats.num_values == 0) {
				// the writer only counts the values of columns it collects statistics for
				column_stats.has_num_values = false;
				column_stats.has_null_count = false;
			}
			if (column_stats.null_count > 0 && column_names.size() == 1) {
				// we wrote NULL values to a base column - verify NOT NULL constraint
				Identifier column_name(column_names[0]);
				if (global_state.not_null_fields.count(column_name)) {
					table.ThrowNotNullViolation(column_name);
				}
			}

			if (skipped_fields.count(field_id.GetFieldIndex().index)) {
				column_stats.ClearBounds();
			}
			data_file.column_stats.insert(make_pair(field_id.GetFieldIndex(), std::move(column_stats)));
		}
		// finalize variant stats
		for (auto &entry : variant_stats) {
			data_file.column_stats.insert(make_pair(entry.first, entry.second.Finalize()));
		}
		// extract the partition info
		auto partition_info = chunk.GetValue(5, r);
		if (!partition_info.IsNull()) {
			auto &partition_children = MapValue::GetChildren(partition_info);
			for (idx_t col_idx = 0; col_idx < partition_children.size(); col_idx++) {
				auto &struct_children = StructValue::GetChildren(partition_children[col_idx]);

				DuckLakeFilePartition file_partition_info;
				file_partition_info.partition_column_idx = col_idx;
				file_partition_info.partition_value = struct_children[1];
				data_file.partition_values.push_back(std::move(file_partition_info));
			}
		}
		if (data_file.row_count == 0) {
			global_state.empty_files.push_back(std::move(data_file.file_name));
			continue;
		}
		if (set_snapshot_id && !data_file.begin_snapshot.IsValid()) {
			throw InvalidInputException("Did not find written snapshot id - but operation requires it to be set");
		}

		global_state.written_files.push_back(std::move(data_file));
	}
}

SinkResultType DuckLakeInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	AddWrittenFiles(global_state, chunk, encryption_key, partition_id);
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType DuckLakeInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<DuckLakeInsertGlobalState>();
	auto value = Value::BIGINT(NumericCast<int64_t>(global_state.total_insert_count));
	chunk.data[0].Append(value);
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}
//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
void DuckLakeInsert::RemoveEmptyFiles(ClientContext &context, DuckLakeInsertGlobalState &gstate) {
	if (gstate.empty_files.empty()) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	fs.RemoveFiles(gstate.empty_files);
	gstate.empty_files.clear();
}

SinkFinalizeType DuckLakeInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();

	RemoveEmptyFiles(context, global_state);
	for (auto &data_file : global_state.written_files) {
		global_state.total_insert_count += data_file.row_count;
	}
	auto &transaction = DuckLakeTransaction::Get(context, global_state.table.catalog);
	transaction.AppendFiles(global_state.table.GetTableId(), std::move(global_state.written_files));
	if (reads_table) {
		// a concurrent insert could have produced rows that would have changed what we inserted
		transaction.MarkDeleteAttempted(global_state.table.GetTableId());
	}

	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string DuckLakeInsert::GetName() const {
	return table ? "DUCKLAKE_INSERT" : "DUCKLAKE_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<string> DuckLakeInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = (table ? table->name : info->Base().GetTableName()).GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
CopyFunctionCatalogEntry &DuckLakeFunctions::GetCopyFunction(ClientContext &context, const Identifier &name) {
	D_ASSERT(!name.empty());
	auto &system_catalog = Catalog::GetSystemCatalog(context);

	auto entry = system_catalog.GetEntry<CopyFunctionCatalogEntry>(
	    context, QualifiedName(system_catalog.GetName(), Identifier::DefaultSchema(), name),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		throw MissingExtensionException(
		    "Could not load the copy function for %s. Try explicitly loading the %s extension", name, name);
	}
	return *entry;
}

static Value GetFieldIdValue(const DuckLakeFieldId &field_id) {
	auto field_id_value = Value::BIGINT(NumericCast<int64_t>(field_id.GetFieldIndex().index));
	if (!field_id.HasChildren()) {
		// primitive type - return the field-id directly
		return field_id_value;
	}
	// nested type - generate a struct and recurse into children
	child_list_t<Value> values;
	values.emplace_back("__duckdb_field_id", std::move(field_id_value));
	for (auto &child : field_id.Children()) {
		values.emplace_back(child->Name(), GetFieldIdValue(*child));
	}
	return Value::STRUCT(std::move(values));
}

static bool WriteRowId(InsertVirtualColumns virtual_columns) {
	return virtual_columns == InsertVirtualColumns::WRITE_ROW_ID ||
	       virtual_columns == InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID;
}

static bool WriteSnapshotId(InsertVirtualColumns virtual_columns) {
	return virtual_columns == InsertVirtualColumns::WRITE_ROW_ID_AND_SNAPSHOT_ID;
}

Identifier DuckLakeInsert::InternalColumnName(const DuckLakeFieldData &field_data, const Identifier &name) {
	vector<Identifier> names;
	for (auto &field_id : field_data.GetFieldIds()) {
		names.push_back(field_id->Name());
	}
	// the reader finds internal columns by field id, so their name in the file only has to be unique
	names.push_back(name);
	QueryResult::DeduplicateColumns(names);
	return names.back();
}

static Value WrittenFieldIds(DuckLakeFieldData &field_data, InsertVirtualColumns virtual_columns) {
	child_list_t<Value> values;
	for (idx_t c_idx = 0; c_idx < field_data.GetColumnCount(); c_idx++) {
		auto &field_id = field_data.GetByRootIndex(PhysicalIndex(c_idx));
		values.emplace_back(field_id.Name(), GetFieldIdValue(field_id));
	}
	if (WriteRowId(virtual_columns)) {
		values.emplace_back(DuckLakeInsert::InternalColumnName(field_data, "_ducklake_internal_row_id"),
		                    Value::BIGINT(MultiFileReader::ROW_ID_FIELD_ID));
	}
	if (WriteSnapshotId(virtual_columns)) {
		values.emplace_back(DuckLakeInsert::InternalColumnName(field_data, "_ducklake_internal_snapshot_id"),
		                    Value::BIGINT(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID));
	}
	return Value::STRUCT(std::move(values));
}

DuckLakeCopyInput::DuckLakeCopyInput(ClientContext &context, DuckLakeTableEntry &table, const string &hive_partition)
    : catalog(table.ParentCatalog().Cast<DuckLakeCatalog>()), columns(table.GetColumns()),
      data_path(table.DataPath() + hive_partition) {
	partition_data = table.GetPartitionData();
	field_data = table.GetFieldData();
	schema_id = table.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId();
	table_id = table.GetTableId();
	table_options = table.GetTableOptions();
	encryption_key = catalog.GenerateEncryptionKey(context);
}

DuckLakeCopyInput::DuckLakeCopyInput(ClientContext &context, DuckLakeSchemaEntry &schema, const ColumnList &columns,
                                     const string &data_path_p, DuckLakeFieldData &field_data_p,
                                     optional_ptr<DuckLakePartition> partition_data_p)
    : catalog(schema.ParentCatalog().Cast<DuckLakeCatalog>()), columns(columns), data_path(data_path_p) {
	field_data = &field_data_p;
	partition_data = partition_data_p;
	schema_id = schema.GetSchemaId();
	encryption_key = catalog.GenerateEncryptionKey(context);
}

const DuckLakeFieldId &DuckLakeInsert::GetTopLevelColumn(DuckLakeCopyInput &copy_input, FieldIndex field_id,
                                                         optional_idx &index) {
	if (!copy_input.field_data) {
		throw InvalidInputException("Partitioning requires field ids");
	}
	auto entry = copy_input.field_data->GetByFieldIndex(field_id);
	if (!entry) {
		throw InvalidInputException("Partitioned column not found");
	}
	auto &top_level_field_ids = copy_input.field_data->GetFieldIds();
	for (idx_t col_idx = 0; col_idx < top_level_field_ids.size(); col_idx++) {
		if (top_level_field_ids[col_idx].get() == entry.get()) {
			index = col_idx;
			return *entry;
		}
	}
	throw InvalidInputException("Partitioning is only supported on top-level columns");
}

static unique_ptr<Expression> CreateColumnReference(DuckLakeCopyInput &copy_input, const LogicalType &type,
                                                    idx_t column_index) {
	if (copy_input.get_table_index.IsValid()) {
		// logical plan generation: generate a bound column ref
		ColumnBinding column_binding(TableIndex(copy_input.get_table_index.GetIndex()), ProjectionIndex(column_index));
		return make_uniq<BoundColumnRefExpression>(type, column_binding);
	}
	// physical plan generation: generate a reference directly
	return make_uniq<BoundReferenceExpression>(type, column_index);
}

static unique_ptr<Expression> GetColumnReference(DuckLakeCopyInput &copy_input, FieldIndex field_id) {
	optional_idx index;
	auto &column_field_id = DuckLakeInsert::GetTopLevelColumn(copy_input, field_id, index);
	return CreateColumnReference(copy_input, column_field_id.Type(), index.GetIndex());
}

static unique_ptr<Expression> GetPartitionExpression(ClientContext &context, DuckLakeCopyInput &copy_input,
                                                     const DuckLakePartitionField &field) {
	auto column_expr = GetColumnReference(copy_input, field.field_id);
	return DuckLakePartitionUtils::ApplyPartitionTransform(context, std::move(column_expr), field);
}

static void GeneratePartitionExpressions(ClientContext &context, DuckLakeCopyInput &copy_input,
                                         DuckLakeCopyOptions &copy_options) {
	bool all_identity = true;
	for (auto &field : copy_input.partition_data->fields) {
		if (field.transform.type != DuckLakeTransformType::IDENTITY) {
			all_identity = false;
			break;
		}
	}
	if (all_identity) {
		// all transforms are identity transforms - we can partition on the columns directly
		// just set up the correct references to the partition columns
		for (auto &field : copy_input.partition_data->fields) {
			optional_idx col_idx;
			DuckLakeInsert::GetTopLevelColumn(copy_input, field.field_id, col_idx);
			copy_options.copy->partition_columns.push_back(col_idx.GetIndex());
		}
		return;
	}
	idx_t virtual_column_count = static_cast<idx_t>(WriteRowId(copy_input.virtual_columns)) +
	                             static_cast<idx_t>(WriteSnapshotId(copy_input.virtual_columns));
	// if we have partition columns that are NOT identity, we need to compute them separately, and NOT write them
	idx_t partition_column_start = copy_input.columns.PhysicalColumnCount() + virtual_column_count;
	for (idx_t part_idx = 0; part_idx < copy_input.partition_data->fields.size(); part_idx++) {
		copy_options.copy->partition_columns.push_back(partition_column_start++);
	}
	copy_options.copy->write_partition_columns = false;

	idx_t col_idx = 0;
	for (auto &col : copy_input.columns.Physical()) {
		copy_options.projection_list.push_back(CreateColumnReference(copy_input, col.Type(), col_idx++));
	}
	// push any projected virtual columns
	for (idx_t i = 0; i < virtual_column_count; i++) {
		copy_options.projection_list.push_back(CreateColumnReference(copy_input, LogicalType::BIGINT, col_idx++));
	}
	// push the partition expressions
	auto &fields = copy_input.partition_data->fields;
	auto key_names = DuckLakePartitionUtils::GetPartitionKeyNames(*copy_input.partition_data, *copy_input.field_data);
	for (idx_t part_idx = 0; part_idx < fields.size(); part_idx++) {
		auto expr = GetPartitionExpression(context, copy_input, fields[part_idx]);
		copy_options.copy->names.push_back(Identifier(key_names[part_idx]));
		copy_options.copy->expected_types.push_back(expr->GetReturnType());
		copy_options.projection_list.push_back(std::move(expr));
	}
}

unique_ptr<CopyInfo> DuckLakeInsert::GetParquetCopyInfo(const string &file_path, Value field_ids,
                                                        const string &encryption_key) {
	auto info = make_uniq<CopyInfo>();
	info->file_path = file_path;
	info->format = "parquet";
	info->is_from = false;
	info->options["field_ids"].push_back(std::move(field_ids));
	if (!encryption_key.empty()) {
		info->options["encryption_config"].push_back(ParquetFileScanner::EncryptionConfig(encryption_key));
	}
	return info;
}

void DuckLakeInsert::AddParquetOptions(const DuckLakeCatalog &catalog, SchemaIndex schema_id, TableIndex table_id,
                                       optional_ptr<const map<string, string>> table_options, CopyInfo &info) {
	static const pair<const char *, const char *> PARQUET_OPTIONS[] = {
	    {"parquet_compression", "compression"},
	    {"parquet_version", "parquet_version"},
	    {"parquet_compression_level", "compression_level"}};
	for (auto &option : PARQUET_OPTIONS) {
		string option_value;
		if (catalog.TryGetConfigOption(option.first, option_value, schema_id, table_id, table_options)) {
			info.options[option.second].emplace_back(option_value);
		}
	}
	// the writer accepts a compression level only for ZSTD, which a table can override
	auto compression = info.options.find("compression");
	if (compression == info.options.end() || !StringUtil::CIEquals(compression->second[0].ToString(), "zstd")) {
		info.options.erase("compression_level");
	}
	// Always use native parquet geometry for writing
	info.options["geoparquet_version"].emplace_back("NONE");
}

void DuckLakeInsert::GetRowGroupLimits(const DuckLakeCatalog &catalog, SchemaIndex schema_id, TableIndex table_id,
                                       optional_ptr<const map<string, string>> table_options, idx_t &row_group_size,
                                       optional_idx &row_group_size_bytes) {
	// the batch copy computes with its sizes as BIGINT, and no row group reaches a larger size
	static constexpr idx_t MAXIMUM_BATCH_SIZE = NumericLimits<int64_t>::Maximum();
	row_group_size = MinValue<idx_t>(catalog.GetConfigOption<idx_t>("parquet_row_group_size", schema_id, table_id,
	                                                                DEFAULT_ROW_GROUP_SIZE, table_options),
	                                 MAXIMUM_BATCH_SIZE);
	string size_bytes;
	if (catalog.TryGetConfigOption("parquet_row_group_size_bytes", size_bytes, schema_id, table_id, table_options)) {
		row_group_size_bytes = DBConfig::ParseMemoryLimit(size_bytes + " bytes");
		if (row_group_size_bytes.IsValid()) {
			row_group_size_bytes = MinValue<idx_t>(row_group_size_bytes.GetIndex(), MAXIMUM_BATCH_SIZE);
		}
	}
}

//! The field ids of a column as its file holds them, in the form the parquet writer takes, and the type to write
static Value FileFieldIds(const LogicalType &type, const MultiFileColumnDefinition &column,
                          const DuckLakeMergedDataFile &data_file, LogicalType &written_type) {
	auto &path = data_file.path;
	if (column.identifier.IsNull()) {
		throw InvalidInputException("Cannot write the data file %s again, its column \"%s\" holds no field id", path,
		                            column.name.GetIdentifierName());
	}
	auto field_id = column.identifier.DefaultCastAs(LogicalType::BIGINT);
	if (!DuckLakeTypes::IsNested(type)) {
		// the plain reader of a file widens timestamps of seconds and milliseconds, the catalog names what was written
		auto column_type = data_file.column_types.find(field_id.GetValue<idx_t>());
		bool widened = column_type != data_file.column_types.end() && type.id() == LogicalTypeId::TIMESTAMP &&
		               (column_type->second.id() == LogicalTypeId::TIMESTAMP_MS ||
		                column_type->second.id() == LogicalTypeId::TIMESTAMP_SEC);
		written_type = widened ? column_type->second : type;
		return field_id;
	}
	auto child_types = LogicalType::GetNamedChildTypes(type);
	// the reader holds the entries of a MAP as one child above its keys and values
	reference<const vector<MultiFileColumnDefinition>> children(column.children);
	if (type.id() == LogicalTypeId::MAP && children.get().size() == 1) {
		children = children.get()[0].children;
	}
	if (children.get().size() != child_types.size()) {
		throw InvalidInputException("Cannot write the data file %s again, its column \"%s\" holds %d nested fields "
		                            "where its type %s has %d",
		                            path, column.name.GetIdentifierName(), children.get().size(), type.ToString(),
		                            child_types.size());
	}
	child_list_t<Value> values;
	values.emplace_back("__duckdb_field_id", std::move(field_id));
	for (auto &child_type : child_types) {
		auto &child = children.get()[values.size() - 1];
		LogicalType written_child_type;
		values.emplace_back(child_type.first, FileFieldIds(child_type.second, child, data_file, written_child_type));
		child_type.second = std::move(written_child_type);
	}
	written_type = LogicalType::ConstructNestedType(type, std::move(child_types));
	return Value::STRUCT(std::move(values));
}

//! The leaf of a file that a statistics name of the parquet writer leads to, with where the fields of a variant begin
static bool FindStatsField(const vector<string> &path, const vector<Identifier> &names,
                           const vector<LogicalType> &types, const vector<MultiFileColumnDefinition> &columns,
                           idx_t &field_id, LogicalType &field_type, optional_idx &variant_offset) {
	reference<const vector<MultiFileColumnDefinition>> level(columns);
	child_list_t<LogicalType> level_types;
	for (idx_t col_idx = 0; col_idx < names.size(); col_idx++) {
		level_types.emplace_back(names[col_idx], types[col_idx]);
	}
	for (idx_t depth = 0; depth < path.size(); depth++) {
		optional_idx child_idx;
		for (idx_t idx = 0; idx < level_types.size(); idx++) {
			if (StringUtil::CIEquals(level_types[idx].first.GetIdentifierName(), path[depth])) {
				child_idx = idx;
				break;
			}
		}
		if (!child_idx.IsValid()) {
			return false;
		}
		auto &column = level.get()[child_idx.GetIndex()];
		if (column.identifier.IsNull()) {
			return false;
		}
		field_id = column.identifier.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
		field_type = level_types[child_idx.GetIndex()].second;
		if (field_type.id() == LogicalTypeId::VARIANT) {
			variant_offset = depth + 1;
			return depth + 1 < path.size();
		}
		if (depth + 1 == path.size()) {
			return !DuckLakeTypes::IsNested(field_type);
		}
		if (!DuckLakeTypes::IsNested(field_type)) {
			return false;
		}
		level_types = LogicalType::GetNamedChildTypes(field_type);
		level = column.children;
		if (field_type.id() == LogicalTypeId::MAP && level.get().size() == 1) {
			level = level.get()[0].children;
		}
		if (level.get().size() != level_types.size()) {
			return false;
		}
	}
	return false;
}

DuckLakeDataFile DuckLakeInsert::MoveSnapshots(ClientContext &context, DuckLakeTransaction &transaction,
                                               const DuckLakeMergedDataFile &data_file, idx_t fork, idx_t offset,
                                               const std::function<void(const string &)> &on_create) {
	DuckLakeFileData committed_file;
	committed_file.path = data_file.path;
	committed_file.encryption_key = data_file.encryption_key;
	committed_file.file_size_bytes = data_file.file_size_bytes;
	committed_file.footer_size = data_file.footer_size;
	ParquetFileScanner scanner(context, committed_file, true);
	auto &types = scanner.GetTypes();
	auto &names = scanner.GetNames();
	auto &columns = scanner.GetColumns();
	// the file is written with the columns and the field ids it holds, the reader finds its columns by them
	child_list_t<Value> field_ids;
	vector<LogicalType> written_types;
	optional_idx snapshot_column;
	for (idx_t col_idx = 0; col_idx < columns.size(); col_idx++) {
		auto &column = columns[col_idx];
		LogicalType written_type;
		field_ids.emplace_back(names[col_idx], FileFieldIds(types[col_idx], column, data_file, written_type));
		written_types.push_back(std::move(written_type));
		if (types[col_idx].id() == LogicalTypeId::BIGINT &&
		    column.identifier.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>() ==
		        MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID) {
			snapshot_column = col_idx;
		}
	}
	if (!snapshot_column.IsValid()) {
		throw InvalidInputException("Cannot write the data file %s again, it holds no snapshot of its rows",
		                            data_file.path);
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto file_name = DuckLakeUtil::JoinPath(fs, StringUtil::GetFilePath(data_file.path),
	                                        "ducklake-" + transaction.GenerateUUID() + ".parquet");
	auto info = GetParquetCopyInfo(file_name, Value::STRUCT(std::move(field_ids)), data_file.encryption_key);
	AddParquetOptions(transaction.GetCatalog(), data_file.schema_id, data_file.table_id, nullptr, *info);

	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");
	CopyFunctionBindInput bind_input(*info);
	auto function_data = copy_fun.function.copy_to_bind(context, bind_input, names, written_types);
	on_create(file_name);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, file_name);
	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);
	// a row group is written when it holds the rows or the bytes its table sets
	idx_t row_group_size;
	optional_idx row_group_size_bytes;
	GetRowGroupLimits(transaction.GetCatalog(), data_file.schema_id, data_file.table_id, nullptr, row_group_size,
	                  row_group_size_bytes);
	auto row_group = make_uniq<ColumnDataCollection>(context, written_types);
	CopyBatchSlicer row_group_slicer(written_types, row_group_size_bytes);
	auto write_row_group = [&]() {
		if (row_group->Count() == 0) {
			return;
		}
		auto prepared_row_group =
		    copy_fun.function.prepare_batch(context, *function_data, *copy_global_state, std::move(row_group));
		copy_fun.function.flush_batch(context, *function_data, *copy_global_state, *prepared_row_group);
		row_group = make_uniq<ColumnDataCollection>(context, written_types);
	};

	auto fork_snapshot = NumericCast<int64_t>(fork);
	auto snapshot_offset = NumericCast<int64_t>(offset);
	DataChunk chunk;
	chunk.Initialize(context, types);
	DataChunk written_chunk;
	written_chunk.Initialize(context, written_types);
	while (scanner.Scan(chunk)) {
		auto &snapshot_vector = chunk.data[snapshot_column.GetIndex()];
		snapshot_vector.Flatten();
		auto snapshot_ids = FlatVector::GetDataMutable<int64_t>(snapshot_vector);
		auto &validity = FlatVector::Validity(snapshot_vector);
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			if (validity.RowIsValid(row_idx) && snapshot_ids[row_idx] > fork_snapshot) {
				snapshot_ids[row_idx] += snapshot_offset;
			}
		}
		written_chunk.Reset();
		for (idx_t col_idx = 0; col_idx < types.size(); col_idx++) {
			auto &scanned = chunk.data[col_idx];
			auto &written = written_chunk.data[col_idx];
			if (written_types[col_idx] == types[col_idx]) {
				written.Reference(scanned);
				continue;
			}
			VectorOperations::Cast(context, scanned, written, chunk.size());
			// a file of the narrower unit holds no value that unit cannot hold
			Vector restored(types[col_idx], chunk.size());
			VectorOperations::Cast(context, written, restored, chunk.size());
			SelectionVector changed(chunk.size());
			if (VectorOperations::DistinctFrom(scanned, restored, nullptr, chunk.size(), &changed, nullptr) > 0) {
				throw InvalidInputException("Cannot write the data file %s again, its column \"%s\" holds values that "
				                            "its type %s in the catalog cannot hold",
				                            data_file.path, names[col_idx].GetIdentifierName(),
				                            written_types[col_idx].ToString());
			}
		}
		written_chunk.SetChildCardinality(chunk.size());
		idx_t written_rows = 0;
		while (written_rows < written_chunk.size()) {
			auto &slice = row_group_slicer.Slice(written_chunk, written_rows, *row_group);
			row_group->Append(slice);
			const CopyFunctionBatchAnalyzer row_group_limits(*row_group, row_group_size, row_group_size_bytes);
			if (row_group_limits.MeetsFlushCriteria()) {
				write_row_group();
			}
		}
	}
	write_row_group();
	copy_fun.function.copy_to_finalize(context, *function_data, *copy_global_state);

	DuckLakeDataFile written_file;
	written_file.file_name = file_name;
	written_file.row_count = stats.row_count;
	written_file.file_size_bytes = stats.file_size_bytes;
	written_file.footer_size = stats.footer_size_bytes.GetValue<idx_t>();
	auto row_group_count = stats.extra_info.find("row_group_count");
	if (row_group_count != stats.extra_info.end() && !row_group_count->second.IsNull()) {
		written_file.row_group_count = row_group_count->second.GetValue<idx_t>();
	}
	written_file.encryption_key = data_file.encryption_key;
	// the catalog holds the size of each column in its file and the fields a variant is shredded into
	set<string> stats_names;
	for (auto &entry : stats.column_statistics) {
		stats_names.insert(entry.first);
	}
	map<idx_t, PartialVariantStats> variant_stats;
	// the names come in their order, the metadata of a variant ahead of the fields it types
	for (auto &stats_name : stats_names) {
		auto &column_stats = stats.column_statistics[stats_name];
		auto column_size = column_stats.find("column_size_bytes");
		if (column_size == column_stats.end()) {
			continue;
		}
		idx_t field_id;
		LogicalType field_type;
		optional_idx variant_offset;
		auto path = DuckLakeUtil::ParseQuotedList(stats_name, '.');
		if (!FindStatsField(path, names, written_types, columns, field_id, field_type, variant_offset)) {
			continue;
		}
		if (field_id == MultiFileReader::ROW_ID_FIELD_ID ||
		    field_id == MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID) {
			continue;
		}
		if (!variant_offset.IsValid()) {
			DuckLakeColumnStats field_stats(field_type);
			field_stats.column_size_bytes = StringUtil::ToUnsigned(column_size->second.ToString());
			written_file.column_stats.emplace(FieldIndex(field_id), std::move(field_stats));
			continue;
		}
		vector<Value> stats_list;
		for (auto &stat : column_stats) {
			stats_list.push_back(Value::STRUCT({{"key", Value(stat.first)}, {"value", Value(stat.second.ToString())}}));
		}
		variant_stats[field_id].ParseVariantStats(path, variant_offset.GetIndex(), stats_list);
	}
	for (auto &entry : variant_stats) {
		written_file.column_stats.emplace(FieldIndex(entry.first), entry.second.Finalize());
	}
	return written_file;
}

DuckLakeCopyOptions DuckLakeInsert::GetCopyOptions(ClientContext &context, DuckLakeCopyInput &copy_input) {
	auto &catalog = copy_input.catalog;
	// generate the field ids to be written by the parquet writer
	auto info =
	    GetParquetCopyInfo(copy_input.data_path, WrittenFieldIds(*copy_input.field_data, copy_input.virtual_columns),
	                       copy_input.encryption_key);
	auto &schema_id = copy_input.schema_id;
	auto &table_id = copy_input.table_id;
	AddParquetOptions(catalog, schema_id, table_id, &copy_input.table_options, *info);
	string per_thread_output_str;
	bool per_thread_output = false;
	if (catalog.TryGetConfigOption("per_thread_output", per_thread_output_str, schema_id, table_id,
	                               &copy_input.table_options)) {
		per_thread_output = per_thread_output_str == "true";
	}
	idx_t target_file_size = catalog.GetTargetFileSize(context, schema_id, table_id, &copy_input.table_options);

	// Get Parquet Copy function
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");

	auto &fs = FileSystem::GetFileSystem(context);
	DuckLakeUtil::EnsureDirectoryExists(fs, copy_input.data_path);

	// Bind Copy Function
	CopyFunctionBindInput bind_input(*info);

	auto names_to_write = StringsToIdentifiers(copy_input.columns.GetColumnNames());
	auto types_to_write = copy_input.columns.GetColumnTypes();
	if (WriteRowId(copy_input.virtual_columns)) {
		names_to_write.push_back(InternalColumnName(*copy_input.field_data, "_ducklake_internal_row_id"));
		types_to_write.push_back(LogicalType::BIGINT);
	}
	if (WriteSnapshotId(copy_input.virtual_columns)) {
		names_to_write.push_back(InternalColumnName(*copy_input.field_data, "_ducklake_internal_snapshot_id"));
		types_to_write.push_back(LogicalType::BIGINT);
	}

	auto function_data = copy_fun.function.copy_to_bind(context, bind_input, names_to_write, types_to_write);

	DuckLakeCopyOptions result;
	result.copy =
	    make_uniq<LogicalCopyToFile>(copy_fun.function, std::move(function_data), std::move(info), TableIndex());
	auto &copy = *result.copy;
	copy.use_tmp_file = false;
	copy.filename_pattern.SetFilenamePattern("ducklake-{uuidv7}");
	static constexpr idx_t MINIMUM_WRITE_FILE_SIZE = 4096;
	copy.file_size_bytes = MaxValue<idx_t>(target_file_size, MINIMUM_WRITE_FILE_SIZE);
	copy.rotate = true;
	idx_t batch_size;
	GetRowGroupLimits(catalog, schema_id, table_id, &copy_input.table_options, batch_size, copy.batch_size_bytes);
	copy.batch_size = batch_size;
	if (GetPartitionId(copy_input.partition_data).IsValid()) {
		copy.partition_output = true;
		copy.write_empty_file = true;
	} else {
		copy.partition_output = false;
		copy.write_empty_file = false;
	}
	copy.file_path = PhysicalCopyToFile::GetTrimmedPath(context, copy_input.data_path);
	copy.file_extension = "parquet";
	copy.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	copy.per_thread_output = per_thread_output;
	copy.write_partition_columns = true;
	copy.return_type = CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	copy.hive_file_pattern =
	    catalog.UseHiveFilePattern(copy_input.encryption_key.empty(), schema_id, table_id, &copy_input.table_options);
	copy.names = names_to_write;
	copy.expected_types = types_to_write;

	if (copy.partition_output) {
		// generate the partition expressions
		GeneratePartitionExpressions(context, copy_input, result);
		if (copy.hive_file_pattern && !copy.partition_columns.empty()) {
			copy.partition_path_expression = DuckLakePartitionUtils::CreatePartitionPathExpression(context, copy);
			copy.hive_file_pattern = !copy.partition_path_expression;
		}
	}
	return result;
}

static void GenerateProjection(ClientContext &context, PhysicalPlanGenerator &planner,
                               vector<unique_ptr<Expression>> &expressions, optional_ptr<PhysicalOperator> &plan) {
	// push the projection
	vector<LogicalType> types;
	for (auto &expr : expressions) {
		types.push_back(expr->GetReturnType());
	}
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(expressions), plan->estimated_cardinality);
	proj.children.push_back(*plan);
	plan = proj;
}

PhysicalOperator &DuckLakeInsert::PlanCopyForInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                                    DuckLakeCopyInput &copy_input,
                                                    optional_ptr<PhysicalOperator> plan) {
	auto copy_options = GetCopyOptions(context, copy_input);
	auto &copy = *copy_options.copy;
	if (!copy_options.projection_list.empty()) {
		// generate a projection
		GenerateProjection(context, planner, copy_options.projection_list, plan);
	}

	copy.SetEstimatedCardinality(1);
	copy.ResolveOperatorTypes();
	auto &physical_copy = planner.CreatePlan(copy, *plan).Cast<PhysicalCopyToFile>();
	if (copy_input.ordered_input) {
		PreserveSortedOrder(physical_copy);
	}
	return physical_copy;
}

void DuckLakeInsert::PreserveSortedOrder(PhysicalCopyToFile &physical_copy) {
	if (!physical_copy.function.execution_mode) {
		return;
	}
	// the rows are sorted and the batch copy operator does not rotate files by size
	auto execution_mode = physical_copy.function.execution_mode(true, false);
	physical_copy.parallel = execution_mode == CopyFunctionExecutionMode::PARALLEL_COPY_TO_FILE;
}

PhysicalOperator &DuckLakeInsert::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                             DuckLakeTableEntry &table, string encryption_key) {
	vector<LogicalType> return_types;
	return_types.emplace_back(LogicalType::BIGINT);
	return planner.Make<DuckLakeInsert>(return_types, table, GetPartitionId(table.GetPartitionData()),
	                                    std::move(encryption_key));
}

string DuckLakeCatalog::GenerateEncryptionKey(ClientContext &context) const {
	if (Encryption() != DuckLakeEncryption::ENCRYPTED) {
		// not encrypted
		return string();
	}
	// 32 bytes = AES-256; generation only, existing keys are read back at whatever length they were
	// written, so no migration is implied
	static constexpr const idx_t ENCRYPTION_KEY_SIZE = 32;
	data_t bytes[ENCRYPTION_KEY_SIZE];
	EncryptionEngine::GenerateRandomKey(DatabaseInstance::GetDatabase(context), bytes, ENCRYPTION_KEY_SIZE);
	return string(char_ptr_cast(bytes), ENCRYPTION_KEY_SIZE);
}

//! Rebinds a prepared statement on every execution if it inserts with sort keys that depend on the session
class DuckLakeSortRebindState : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_sort_rebind";

	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		auto &physical_plan = info.prepared_statement.physical_plan;
		if (physical_plan && SortRequiresRebind(physical_plan->Root())) {
			return RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}

private:
	static bool SortRequiresRebind(const PhysicalOperator &op) {
		auto insert = dynamic_cast<const DuckLakeInsert *>(&op);
		if (insert && insert->sort_requires_rebind) {
			return true;
		}
		for (auto &child : op.GetChildren()) {
			if (SortRequiresRebind(child.get())) {
				return true;
			}
		}
		return false;
	}
};

//! Wrap the plan in an ORDER BY on the sort keys, usable before the table entry exists (CTAS)
static optional_ptr<PhysicalOperator> PlanInsertSort(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     PhysicalOperator &plan, SchemaCatalogEntry &schema,
                                                     const ColumnList &columns, const Identifier &table_name,
                                                     const DuckLakeSort &sort_data, bool &requires_rebind) {
	auto binder = Binder::CreateBinder(context);
	TableIndex table_index(0);
	auto orders = DuckLakeCompactor::BindSortOrders(*binder, schema, columns, table_name, table_index,
	                                                DuckLakeCompactor::ParseSortOrders(sort_data));
	// the sort keys are bound after the statement, which can neither register their writes nor rebind for them
	auto &properties = binder->GetStatementProperties();
	auto &catalog_name = schema.ParentCatalog().GetName();
	auto verify_database = [&](const Identifier &database) {
		if (!(database == catalog_name)) {
			throw BinderException("The sort keys of table %s use database %s, which is not supported when inserting. "
			                      "Use ALTER TABLE ... RESET SORTED BY to remove them",
			                      SQLIdentifier(table_name.GetIdentifierName()),
			                      SQLIdentifier(database.GetIdentifierName()));
		}
	};
	for (auto &entry : properties.modified_databases) {
		verify_database(entry.first);
	}
	for (auto &entry : properties.read_databases) {
		verify_database(entry.first);
	}
	if (orders.empty()) {
		return nullptr;
	}
	// the sort keys are bound after the statement, so the statement cannot know that they need a rebind
	if (binder->GetStatementProperties().always_require_rebind) {
		requires_rebind = true;
		context.registered_state->GetOrCreate<DuckLakeSortRebindState>(DuckLakeSortRebindState::KEY);
	}

	// Convert BoundColumnRefExpression to BoundReferenceExpression for physical plan
	auto bindings = LogicalOperator::GenerateColumnBindings(table_index, plan.GetTypes().size());
	ColumnBindingResolver resolver(std::move(bindings), plan.GetTypes());
	for (auto &order : orders) {
		resolver.VisitExpression(&order.expression);
	}

	auto projection_map = PhysicalJoin::FillProjectionMap(plan, {});
	auto &order_op = planner.Make<PhysicalOrder>(plan.types, std::move(orders), std::move(projection_map),
	                                             plan.estimated_cardinality);
	order_op.children.push_back(plan);
	return &order_op;
}

DuckLakeInsertPipeline DuckLakeInsert::PlanInsertPipeline(ClientContext &context, PhysicalPlanGenerator &planner,
                                                          PhysicalOperator &plan, SchemaCatalogEntry &schema,
                                                          const ColumnList &columns, const Identifier &table_name,
                                                          optional_ptr<DuckLakeSort> sort_data, bool sort_on_insert,
                                                          idx_t data_inlining_row_limit) {
	DuckLakeInsertPipeline result {plan, nullptr, false};
	if (sort_data && sort_on_insert) {
		auto sorted_plan = PlanInsertSort(context, planner, result.root.get(), schema, columns, table_name, *sort_data,
		                                  result.sort_requires_rebind);
		if (sorted_plan) {
			result.root = *sorted_plan;
			result.sorted = true;
		}
	}
	if (data_inlining_row_limit > 0) {
		auto &inline_data =
		    planner.Make<DuckLakeInlineData>(result.root.get(), schema.ParentCatalog(), data_inlining_row_limit);
		result.inline_data = inline_data.Cast<DuckLakeInlineData>();
		result.root = inline_data;
		// with sort_on_insert off only the Parquet bound overflow rows are sorted, after inlining
		if (sort_data && !sort_on_insert) {
			auto sorted_plan = PlanInsertSort(context, planner, result.root.get(), schema, columns, table_name,
			                                  *sort_data, result.sort_requires_rebind);
			if (sorted_plan) {
				result.root = *sorted_plan;
				result.sorted = true;
			}
		}
	}
	return result;
}

PhysicalOperator &DuckLakeInsertPipeline::AttachInsert(PhysicalOperator &insert, PhysicalOperator &copy) {
	if (inline_data) {
		inline_data->insert = insert.Cast<DuckLakeInsert>();
	}
	insert.Cast<DuckLakeInsert>().sort_requires_rebind = sort_requires_rebind;
	insert.children.push_back(copy);
	return insert;
}

DuckLakeVerifyNotNull::DuckLakeVerifyNotNull(PhysicalPlan &physical_plan, PhysicalOperator &child,
                                             Identifier table_name, vector<pair<idx_t, Identifier>> columns)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.types, child.estimated_cardinality),
      table_name(std::move(table_name)), columns(std::move(columns)) {
	children.push_back(child);
}

PhysicalOperator &DuckLakeVerifyNotNull::Plan(PhysicalPlanGenerator &planner, DuckLakeTableEntry &table,
                                              PhysicalOperator &plan) {
	auto not_null_fields = table.GetNotNullFields();
	vector<pair<idx_t, Identifier>> columns;
	for (auto &col : table.GetColumns().Physical()) {
		if (!FileStatsShowNulls(col.Type()) && not_null_fields.count(col.Name())) {
			columns.emplace_back(col.Physical().index, col.Name());
		}
	}
	if (columns.empty()) {
		return plan;
	}
	return planner.Make<DuckLakeVerifyNotNull>(plan, table.name, std::move(columns));
}

OperatorResultType DuckLakeVerifyNotNull::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                  GlobalOperatorState &gstate, OperatorState &state) const {
	for (auto &column : columns) {
		if (VectorOperations::HasNull(input.data[column.first])) {
			throw ConstraintException("NOT NULL constraint failed: %s.%s", SQLIdentifier(table_name),
			                          SQLIdentifier(column.second));
		}
	}
	chunk.Reference(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

string DuckLakeVerifyNotNull::GetName() const {
	return "DUCKLAKE_VERIFY_NOT_NULL";
}

PhysicalOperator &DuckLakeCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                              optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into DuckLake table");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into DuckLake table");
	}
	if (!op.column_index_map.empty()) {
		// LCOV_EXCL_START
		plan = planner.ResolveDefaultsProjection(op, *plan);
		// LCOV_EXCL_STOP
	}
	auto &ducklake_table = op.table.Cast<DuckLakeTableEntry>();
	auto &verified_plan = DuckLakeVerifyNotNull::Plan(planner, ducklake_table, *plan);
	auto pipeline = DuckLakeInsert::PlanInsertPipeline(
	    context, planner, verified_plan, ducklake_table.schema, ducklake_table.GetColumns(), ducklake_table.name,
	    ducklake_table.GetSortData(), SortOnInsert(ducklake_table), GetInliningLimit(context, ducklake_table));

	DuckLakeCopyInput copy_input(context, ducklake_table);
	copy_input.ordered_input = pipeline.sorted;
	auto &physical_copy = DuckLakeInsert::PlanCopyForInsert(context, planner, copy_input, pipeline.root.get());
	auto &insert = DuckLakeInsert::PlanInsert(context, planner, ducklake_table, std::move(copy_input.encryption_key));
	return pipeline.AttachInsert(insert, physical_copy);
}

PhysicalOperator &DuckLakeCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     LogicalCreateTable &op, PhysicalOperator &plan) {
	// the copy of the rows would write files before the table is created
	if (OnBranch() && !GetAttached().IsReadOnly()) {
		ThrowUnsupportedOnBranch("schema changes");
	}
	auto &create_info = op.info->Base();
	auto &columns = create_info.columns;
	auto &duck_transaction = DuckLakeTransaction::Get(context, *this);
	auto &duck_schema = op.schema.Cast<DuckLakeSchemaEntry>();

	// The table entry doesn't exist yet; build field/partition/sort specs now so the physical write can use them.
	auto field_data = DuckLakeFieldData::FromColumns(columns, context);
	unique_ptr<DuckLakePartition> partition_data;
	if (!create_info.partition_keys.empty()) {
		partition_data =
		    DuckLakeTableEntry::BuildPartitionData(duck_transaction, columns, *field_data, create_info.partition_keys);
	}
	auto sort_data = DuckLakeTableEntry::BuildSortData(duck_transaction, columns, create_info.sort_keys);
	auto table_options = DuckLakeTableEntry::ParseTableOptions(
	    context, *this, create_info.options, columns, *field_data, partition_data.get(), create_info.GetTableName());

	// No table id yet, so the WITH options stand in for the table scope
	auto pipeline = DuckLakeInsert::PlanInsertPipeline(
	    context, planner, plan, op.schema, columns, create_info.GetTableName(), sort_data.get(),
	    SortOnInsert(duck_schema.GetSchemaId(), TableIndex(), &table_options),
	    GetInliningLimit(context, create_info.GetTableName(), duck_schema.GetSchemaId(), TableIndex(), columns,
	                     &table_options));

	DuckLakeTypes::CheckSupportedTypes(columns, GetDuckLakeVersion());
	auto table_uuid = duck_transaction.GenerateUUID();
	auto table_data_path =
	    duck_schema.GenerateTableDataPath(table_uuid, create_info.GetTableName().GetIdentifierName());

	DuckLakeCopyInput copy_input(context, duck_schema, columns, table_data_path, *field_data, partition_data.get());
	copy_input.table_options = table_options;
	copy_input.ordered_input = pipeline.sorted;
	auto &physical_copy = DuckLakeInsert::PlanCopyForInsert(context, planner, copy_input, pipeline.root.get());

	auto &insert =
	    planner.Make<DuckLakeInsert>(op.types, op.schema, std::move(op.info), std::move(table_uuid),
	                                 std::move(table_data_path), std::move(partition_data), std::move(sort_data),
	                                 std::move(table_options), std::move(copy_input.encryption_key));
	return pipeline.AttachInsert(insert, physical_copy);
}

} // namespace duckdb
