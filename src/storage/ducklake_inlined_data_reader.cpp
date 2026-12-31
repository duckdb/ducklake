#include "storage/ducklake_inlined_data_reader.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"

namespace duckdb {

DuckLakeInlinedDataReader::DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
                                                     Identifier table_name_p)
    : BaseFileReader(info), read_info(read_info), table_name(std::move(table_name_p)) {
}

DuckLakeInlinedDataReader::DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
                                                     shared_ptr<DuckLakeInlinedData> data_p,
                                                     vector<MultiFileColumnDefinition> columns_p)
    : BaseFileReader(info), read_info(read_info), data(std::move(data_p)) {
	columns = std::move(columns_p);
}

void DuckLakeInlinedDataReader::SetCommittedRows(shared_ptr<DuckLakeCommittedInlinedRows> rows) {
	committed_rows = std::move(rows);
}

void DuckLakeInlinedDataReader::GetColumnToRead(const DuckLakeFunctionInfo &read_info,
                                                DuckLakeMetadataManager &metadata_manager,
                                                const DuckLakeInlinedColNames &col_names,
                                                const MultiFileColumnDefinition &col, string &column,
                                                LogicalType &type) {
	if (!col.identifier.IsNull() && col.identifier.type().id() == LogicalTypeId::INTEGER) {
		Identifier virtual_column;
		switch (IntegerValue::Get(col.identifier)) {
		case MultiFileReader::ORDINAL_FIELD_ID:
		case MultiFileReader::ROW_ID_FIELD_ID:
			virtual_column = col_names.row_id;
			break;
		case MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID:
			if (read_info.scan_type == DuckLakeScanType::SCAN_DELETIONS) {
				// when scanning deletions end_snapshot is the snapshot marker
				virtual_column = col_names.end_snapshot;
			} else {
				virtual_column = col_names.begin_snapshot;
			}
			break;
		default:
			break;
		}
		if (!virtual_column.empty()) {
			column = SQLIdentifier::ToString(virtual_column);
			type = LogicalType::BIGINT;
			return;
		}
	}
	column = SQLIdentifier::ToString(col.name);
	if (read_info.scan_type != DuckLakeScanType::SCAN_FOR_FLUSH) {
		// the flush source already casts its columns
		column = metadata_manager.CastColumnToTarget(column, col.type);
	}
	type = col.type;
}

shared_ptr<DuckLakeCommittedInlinedRows>
DuckLakeInlinedDataReader::ReadCommittedRows(DuckLakeFunctionInfo &read_info, const Identifier &table_name,
                                             const vector<MultiFileColumnDefinition> &columns,
                                             optional_idx &next_file_id) {
	auto transaction = read_info.GetTransaction();
	auto &metadata_manager = transaction->GetMetadataManager();
	auto col_names = metadata_manager.InlinedColNames();
	auto result = make_shared_ptr<DuckLakeCommittedInlinedRows>();
	vector<LogicalType> types;
	for (auto &col : columns) {
		string column;
		LogicalType type;
		GetColumnToRead(read_info, metadata_manager, col_names, col, column, type);
		result->columns.push_back(std::move(column));
		types.push_back(std::move(type));
	}
	auto &catalog = transaction->GetCatalog();
	if (catalog.OnBranch()) {
		// a branch reads the id counter row, a file any lineage writes since the read takes its id at or above it
		result->columns.push_back("(SELECT next_file_id FROM {METADATA_CATALOG}.ducklake_id_counter)");
	} else if (catalog.SupportsBranching()) {
		// a flush of main since the read takes its file id from the id counter row, at or above this counter
		result->columns.push_back(
		    "(SELECT MAX(next_file_id) FROM {METADATA_CATALOG}.ducklake_snapshot WHERE branch_id = 0)");
	} else {
		result->columns.push_back("(SELECT MAX(next_file_id) FROM {METADATA_CATALOG}.ducklake_snapshot)");
	}
	types.push_back(LogicalType::BIGINT);
	auto query_result = metadata_manager.ReadInlinedData(read_info.snapshot, table_name, result->columns);
	result->rows = metadata_manager.TransformInlinedData(*query_result, types, table_name);
	auto &rows = *result->rows->data;
	if (rows.Count() > 0) {
		auto file_counter = rows.GetValue(types.size() - 1, 0);
		if (file_counter.IsNull() && catalog.OnBranch()) {
			// an id counter table without a row or without a file counter answers a branch NULL
			DuckLakeMetadataManager::ThrowCorruptIdCounter();
		}
		auto file_id = file_counter.GetValue<idx_t>();
		if (!next_file_id.IsValid() || file_id < next_file_id.GetIndex()) {
			next_file_id = file_id;
		}
	}
	return result;
}

//! Select the columns from rows read before, or return nullptr when one of them was not read
static shared_ptr<DuckLakeInlinedData> ProjectCommittedRows(ClientContext &context,
                                                            const DuckLakeCommittedInlinedRows &committed_rows,
                                                            const vector<string> &columns_to_read) {
	auto &source = *committed_rows.rows->data;
	vector<column_t> column_ids;
	vector<LogicalType> types;
	for (auto &column : columns_to_read) {
		auto entry = std::find(committed_rows.columns.begin(), committed_rows.columns.end(), column);
		if (entry == committed_rows.columns.end()) {
			return nullptr;
		}
		column_ids.push_back(NumericCast<column_t>(entry - committed_rows.columns.begin()));
		types.push_back(source.Types()[column_ids.back()]);
	}
	auto result = make_shared_ptr<DuckLakeInlinedData>();
	result->data = make_uniq<ColumnDataCollection>(context, types);
	ColumnDataScanState scan_state;
	source.InitializeScan(scan_state, column_ids);
	DataChunk chunk;
	chunk.Initialize(context, types);
	while (source.Scan(scan_state, chunk)) {
		result->data->Append(chunk);
	}
	return result;
}

static void CastOrReference(ClientContext &context, Vector &source, Vector &result, idx_t count) {
	if (source.GetType() == result.GetType()) {
		result.Reference(source);
		return;
	}
	VectorOperations::Cast(context, source, result, count);
}

//! Inlined data is read whole, so apply a field extract that was pushed into the scan
static void ExtractPushdownField(ClientContext &context, const ColumnIndex &index, Vector &source, Vector &result,
                                 idx_t count) {
	auto &child = index.GetChildIndex(0);
	if (source.GetType().id() == LogicalTypeId::VARIANT) {
		vector<VariantPathComponent> path;
		reference<const ColumnIndex> current(child);
		while (true) {
			path.emplace_back(current.get().GetFieldName());
			if (!current.get().HasChildren()) {
				break;
			}
			current = current.get().GetChildIndex(0);
		}
		Vector extracted(LogicalType::VARIANT(), count);
		VariantUtils::VariantExtract(source, path, extracted, count);
		CastOrReference(context, extracted, result, count);
		return;
	}
	auto &entry = StructVector::GetEntries(source)[child.GetPrimaryIndex()];
	if (child.IsPushdownExtract()) {
		ExtractPushdownField(context, child, entry, result, count);
		return;
	}
	CastOrReference(context, entry, result, count);
}

void DuckLakeInlinedDataReader::ExtractField(ClientContext &context, idx_t column_idx, Vector &source, Vector &result,
                                             idx_t count) {
	auto &column_index = column_indexes[column_idx];
	auto &type = columns[column_index.GetPrimaryIndex()].type;
	if (source.GetType() == type) {
		ExtractPushdownField(context, column_index, source, result, count);
		return;
	}
	// rows that this transaction inserted before a type change still have the old type
	Vector current(type, count);
	VectorOperations::Cast(context, source, current, count);
	ExtractPushdownField(context, column_index, current, result, count);
}

bool DuckLakeInlinedDataReader::HasPushdownExtract() const {
	for (auto &column_index : column_indexes) {
		if (column_index.IsPushdownExtract()) {
			return true;
		}
	}
	return false;
}

bool DuckLakeInlinedDataReader::IsDeferredExtract(idx_t column_idx) const {
	return column_indexes[column_idx].IsPushdownExtract() && (filters || deletion_filter);
}

optional_idx DuckLakeInlinedDataReader::TakeDeferredExtract(idx_t column_idx) {
	for (idx_t i = 0; i < deferred_extracts.size(); i++) {
		if (deferred_extracts[i].first == column_idx) {
			auto scan_column = deferred_extracts[i].second;
			deferred_extracts.erase_at(i);
			return scan_column;
		}
	}
	return optional_idx();
}

void DuckLakeInlinedDataReader::SliceRows(DataChunk &chunk, const SelectionVector &sel, idx_t count) {
	if (count == chunk.size()) {
		return;
	}
	chunk.Slice(sel, count);
	if (!deferred_extracts.empty()) {
		// the deferred extracts are computed from the scanned rows that are left
		scan_chunk.Slice(sel, count);
	}
}

void DuckLakeInlinedDataReader::ComputeDeferredExtract(ClientContext &context, idx_t column_idx, idx_t scan_column,
                                                       DataChunk &chunk) {
	auto count = scan_chunk.size();
	auto &source = scan_chunk.data[scan_column];
	source.Flatten();
	Vector extracted(column_indexes[column_idx].GetScanType(), count);
	ExtractField(context, column_idx, source, extracted, count);
	Vector result(chunk.data[column_idx].GetType(), count);
	if (!TryEvaluateExpression(context, column_idx, extracted, extracted.GetType(), result)) {
		CastOrReference(context, extracted, result, count);
	}
	chunk.data[column_idx].Reference(result);
}

bool DuckLakeInlinedDataReader::TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
                                                  LocalTableFunctionState &lstate) {
	// check if we are the reader responsible for scanning
	lock_guard<mutex> guard(lock);
	if (initialized_scan) {
		return false;
	}
	initialized_scan = true;
	return true;
}

void DuckLakeInlinedDataReader::PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate,
                                            LocalTableFunctionState &lstate) {
	if (!data) {
		// scanning data from a table - read it from the metadata catalog
		auto transaction = read_info.GetTransaction();
		auto &metadata_manager = transaction->GetMetadataManager();
		auto col_names = metadata_manager.InlinedColNames();
		// push the projections directly into the read
		vector<string> columns_to_read;
		vector<LogicalType> expected_types;
		for (auto &column_id : column_indexes) {
			if (!scan_positions.emplace(column_id.GetPrimaryIndex(), columns_to_read.size()).second) {
				// the fields of a column share one read of it
				continue;
			}
			string column;
			LogicalType type;
			GetColumnToRead(read_info, metadata_manager, col_names, columns[column_id.GetPrimaryIndex()], column, type);
			columns_to_read.push_back(std::move(column));
			expected_types.push_back(std::move(type));
		}
		if (deletion_filter) {
			// we have a deletion filter - the deletions are on row-ids, not on ordinals
			// we need to transform from row-ids to ordinals by scanning the ACTUAL row-ids and doing the mapping
			// set-up the scan to emit the row-id column, but to ignore it in the final result
			virtual_columns.resize(column_indexes.size(), InlinedVirtualColumn::NONE);
			columns_to_read.push_back(SQLIdentifier::ToString(col_names.row_id));
			expected_types.push_back(LogicalType::BIGINT);
			virtual_columns.emplace_back(InlinedVirtualColumn::COLUMN_EMPTY);
		}
		if (columns_to_read.empty()) {
			// COUNT(*) - read row_id but don't emit
			columns_to_read.push_back(SQLIdentifier::ToString(col_names.row_id));
			expected_types.push_back(LogicalType::BIGINT);
			virtual_columns.emplace_back(InlinedVirtualColumn::COLUMN_EMPTY);
		}
		const bool shares_columns = columns_to_read.size() < column_indexes.size();
		if ((!expression_map.empty() || HasPushdownExtract() || shares_columns) && virtual_columns.empty()) {
			virtual_columns.resize(column_indexes.size(), InlinedVirtualColumn::NONE);
		}
		if (committed_rows) {
			data = ProjectCommittedRows(context, *committed_rows, columns_to_read);
		}
		if (!data) {
			unique_ptr<QueryResult> query_result;
			switch (read_info.scan_type) {
			case DuckLakeScanType::SCAN_TABLE:
				query_result = metadata_manager.ReadInlinedData(read_info.snapshot, table_name, columns_to_read);
				break;
			case DuckLakeScanType::SCAN_INSERTIONS:
				query_result = metadata_manager.ReadInlinedDataInsertions(*read_info.start_snapshot, read_info.snapshot,
				                                                          table_name, columns_to_read);
				break;
			case DuckLakeScanType::SCAN_DELETIONS:
				query_result = metadata_manager.ReadInlinedDataDeletions(*read_info.start_snapshot, read_info.snapshot,
				                                                         table_name, columns_to_read);
				break;
			case DuckLakeScanType::SCAN_FOR_FLUSH:
				if (read_info.flush_row_ends) {
					// an expiry between the two reads deletes dead rows with their ends, so the ends are read first
					auto &row_ends = *read_info.flush_row_ends;
					row_ends.deleted_rows = metadata_manager.GetDeletedInlinedRowVersions(
					    read_info.table, table_name, read_info.snapshot, row_ends.rehomed_rows);
				}
				query_result = metadata_manager.ReadAllInlinedDataForFlush(
				    read_info.snapshot, table_name, read_info.table, read_info.flush_sort_order_sql, columns_to_read);
				break;
			default:
				throw InternalException("Unknown DuckLake scan type");
			}
			data = metadata_manager.TransformInlinedData(*query_result, expected_types, table_name);
		}
		if (!virtual_columns.empty()) {
			auto scan_types = data->data->Types();
			scan_chunk.Initialize(context, scan_types);
		}
		if (deletion_filter) {
			// map the deleted row-ids to the deleted ordinals to obtain the correct deleted rows
			auto &filter = static_cast<DuckLakeDeleteFilter &>(*deletion_filter);
			vector<idx_t> deleted_ordinals;
			auto &deleted_row_ids = filter.delete_data->deleted_rows;
			idx_t ordinal_position = 0;
			for (auto &chunk : data->data->Chunks()) {
				auto &row_id_vector = chunk.data.back();
				auto row_id_data = FlatVector::GetData<int64_t>(row_id_vector);
				for (idx_t r = 0; r < chunk.size(); r++) {
					// the rows of a REST catalog are not in row id order
					auto row_id = NumericCast<idx_t>(row_id_data[r]);
					if (std::binary_search(deleted_row_ids.begin(), deleted_row_ids.end(), row_id)) {
						deleted_ordinals.push_back(ordinal_position);
					}
					ordinal_position++;
				}
			}
			filter.delete_data->deleted_rows = std::move(deleted_ordinals);
		}
		data->data->InitializeScan(state);
	} else {
		// scanning from transaction-local data - we already have the data
		// push the projections into the scan
		vector<LogicalType> scan_types;
		auto &types = data->data->Types();
		for (idx_t i = 0; i < column_indexes.size(); ++i) {
			auto &column_id = column_indexes[i];
			auto col_id = column_id.GetPrimaryIndex();
			if (col_id >= types.size()) {
				auto &identifier = columns[col_id].identifier;
				auto is_row_id =
				    !identifier.IsNull() && IntegerValue::Get(identifier) == MultiFileReader::ROW_ID_FIELD_ID;
				virtual_columns.emplace_back(is_row_id ? InlinedVirtualColumn::COLUMN_ROW_ID
				                                       : InlinedVirtualColumn::COLUMN_FILE_ROW_NUMBER);
				continue;
			}
			virtual_columns.emplace_back(InlinedVirtualColumn::NONE);
			if (!scan_positions.emplace(col_id, scan_column_ids.size()).second) {
				continue;
			}
			scan_types.push_back(types[col_id]);
			scan_column_ids.push_back(col_id);
		}
		if (!scan_types.empty() || !virtual_columns.empty()) {
			// add an extra column to scan to determine the cardinality
			// this is needed even when all columns are virtual (e.g., only rowid)
			scan_types.push_back(types[0]);
			scan_column_ids.push_back(0);
		}
		scan_chunk.Initialize(context, scan_types);
		data->data->InitializeScan(state, scan_column_ids);
	}
	for (auto &entry : expression_map) {
		auto &expression = *entry.second.expression;
		expression_executors[entry.first.GetIndex()] = make_uniq<ExpressionExecutor>(context, expression);
	}
}

bool DuckLakeInlinedDataReader::TryEvaluateExpression(ClientContext &context, idx_t virtual_col_idx,
                                                      Vector &input_vector, const LogicalType &input_type,
                                                      Vector &output_vector) {
	if (expression_map.empty() || virtual_col_idx >= column_ids.size()) {
		return false;
	}
	auto expr_it = expression_executors.find(virtual_col_idx);
	if (expr_it == expression_executors.end()) {
		return false;
	}
	DataChunk expr_input;
	expr_input.Initialize(Allocator::Get(context), {input_type});
	expr_input.Reset();
	expr_input.data[0].Reference(input_vector);
	expr_input.SetChildCardinality(scan_chunk.size());
	expr_it->second->ExecuteExpression(expr_input, output_vector);
	return true;
}

AsyncResult DuckLakeInlinedDataReader::Scan(ClientContext &context, GlobalTableFunctionState &global_state,
                                            LocalTableFunctionState &local_state, DataChunk &chunk) {
	if (!virtual_columns.empty()) {
		scan_chunk.Reset();
		deferred_extracts.clear();
		data->data->Scan(state, scan_chunk);
		for (idx_t c = 0; c < virtual_columns.size(); c++) {
			switch (virtual_columns[c]) {
			case InlinedVirtualColumn::NONE: {
				auto column_id = scan_positions[column_indexes[c].GetPrimaryIndex()];
				if (IsDeferredExtract(c)) {
					// extracted (and cast) after filtering, only for the rows that pass
					deferred_extracts.emplace_back(c, column_id);
					chunk.data[c].Reference(Value(chunk.data[c].GetType()), count_t(scan_chunk.size()));
					break;
				}
				reference<Vector> source(scan_chunk.data[column_id]);
				unique_ptr<Vector> extracted;
				if (column_indexes[c].IsPushdownExtract()) {
					// extracted as the reader produces it, which the mapping expression or cast takes as its input
					extracted = make_uniq<Vector>(column_indexes[c].GetScanType(), scan_chunk.size());
					ExtractField(context, c, source, *extracted, scan_chunk.size());
					source = *extracted;
				}
				if (TryEvaluateExpression(context, c, source, source.get().GetType(), chunk.data[c])) {
					break;
				}
				CastOrReference(context, source, chunk.data[c], scan_chunk.size());
				break;
			}
			case InlinedVirtualColumn::COLUMN_ROW_ID:
			case InlinedVirtualColumn::COLUMN_FILE_ROW_NUMBER: {
				Vector ordinal_vector(LogicalType::BIGINT);
				if (virtual_columns[c] == InlinedVirtualColumn::COLUMN_ROW_ID) {
					// use preserved row_ids from update inlining
					auto ordinal_data = FlatVector::GetDataMutable<int64_t>(ordinal_vector);
					for (idx_t r = 0; r < scan_chunk.size(); r++) {
						ordinal_data[r] = data->row_ids[file_row_number + r];
					}
					FlatVector::SetSize(ordinal_vector, scan_chunk.size());
				} else {
					VectorOperations::GenerateSequence(ordinal_vector, scan_chunk.size(), file_row_number);
				}
				if (TryEvaluateExpression(context, c, ordinal_vector, LogicalType::BIGINT, chunk.data[c])) {
					continue;
				}
				VectorOperations::Copy(ordinal_vector, chunk.data[c], scan_chunk.size(), 0, 0);
				continue;
			}
			case InlinedVirtualColumn::COLUMN_EMPTY:
				break;
			}
		}
		chunk.SetChildCardinality(scan_chunk.size());
	} else {
		data->data->Scan(state, chunk);
	}
	idx_t scan_count = chunk.size();
	if (scan_count == 0) {
		return AsyncResult(SourceResultType::FINISHED);
	}
	if (filters || deletion_filter) {
		SelectionVector sel;
		idx_t approved_tuple_count = scan_count;
		if (deletion_filter) {
			approved_tuple_count = deletion_filter->Filter(file_row_number, approved_tuple_count, sel);
		}
		if (filters) {
			for (auto &entry : filters->ColumnFilters()) {
				auto &filter = entry.Filter();
				auto column_id = entry.GetIndex().GetIndex();
				if (ExpressionFilter::IsRootOptionalFilter(filter) || IsDeferredExtract(column_id)) {
					continue;
				}
				auto filter_state = TableFilterState::Initialize(context, filter);
				approved_tuple_count = ColumnSegment::FilterSelection(sel, chunk.data[column_id], *filter_state,
				                                                      chunk.size(), approved_tuple_count);
			}
		}
		SliceRows(chunk, sel, approved_tuple_count);
		// a filter on an extracted field runs after the others, so a cast in the extract only sees the rows they pass
		if (filters) {
			for (auto &entry : filters->ColumnFilters()) {
				auto &filter = entry.Filter();
				auto column_id = entry.GetIndex().GetIndex();
				if (ExpressionFilter::IsRootOptionalFilter(filter)) {
					continue;
				}
				auto scan_column = TakeDeferredExtract(column_id);
				if (!scan_column.IsValid()) {
					continue;
				}
				ComputeDeferredExtract(context, column_id, scan_column.GetIndex(), chunk);
				SelectionVector extract_sel;
				auto filter_state = TableFilterState::Initialize(context, filter);
				idx_t extract_count = chunk.size();
				extract_count = ColumnSegment::FilterSelection(extract_sel, chunk.data[column_id], *filter_state,
				                                               chunk.size(), extract_count);
				SliceRows(chunk, extract_sel, extract_count);
			}
		}
		for (auto &deferred : deferred_extracts) {
			ComputeDeferredExtract(context, deferred.first, deferred.second, chunk);
		}
		deferred_extracts.clear();
	}
	file_row_number += NumericCast<int64_t>(scan_count);
	return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
}

void DuckLakeInlinedDataReader::AddVirtualColumn(column_t virtual_column_id) {
	if (virtual_column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
		columns.back().identifier = Value::INTEGER(MultiFileReader::ORDINAL_FIELD_ID);
	} else {
		throw InternalException("Unsupported virtual column id %d for inlined data reader", virtual_column_id);
	}
}

// only reached by pdet/ducklake_internal#112
// LCOV_EXCL_START
string DuckLakeInlinedDataReader::GetReaderType() const {
	return "DuckLake Inlined Data";
}
// LCOV_EXCL_STOP

} // namespace duckdb
