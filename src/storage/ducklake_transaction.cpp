#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_inline_data.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/file_system.hpp"

#include "storage/ducklake_commit_state.hpp"
#include "storage/ducklake_delete.hpp"
#include "storage/ducklake_delete_file_tasks.hpp"
#include "storage/ducklake_transaction_state.hpp"
#include "common/ducklake_types.hpp"
#include "common/ducklake_util.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_macro_entry.hpp"
#include "storage/ducklake_metadata_profile.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/logging/logger.hpp"
#include "storage/ducklake_log_type.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"

#include <algorithm>

namespace duckdb {

bool LocalTableDataChanges::IsEmpty() const {
	if (!new_data_files.empty()) {
		return false;
	}
	if (new_inlined_data) {
		return false;
	}
	if (!new_delete_files.empty()) {
		return false;
	}
	if (!new_inlined_data_deletes.empty()) {
		return false;
	}
	if (!compactions.empty()) {
		return false;
	}
	if (new_inlined_file_deletes) {
		return false;
	}
	return true;
}

bool LocalTableDataChanges::HasNewData() const {
	return !new_data_files.empty() || new_inlined_data;
}

template <class TABLE_CHANGES, class FUNC>
static void ForEachDeleteFile(TABLE_CHANGES &table_changes, FUNC &&callback) {
	for (auto &file_entry : table_changes.new_delete_files) {
		for (auto &file : file_entry.second) {
			callback(file);
		}
	}
	for (auto &data_file : table_changes.new_data_files) {
		for (auto &file : data_file.delete_files) {
			callback(file);
		}
	}
}

void LocalTableDataChanges::AddWrittenFiles(vector<string> &data_files, vector<string> &other_files,
                                            bool include_added_files) const {
	for (auto &file : new_data_files) {
		if (include_added_files || file.created_by_ducklake) {
			data_files.push_back(file.file_name);
		}
	}
	ForEachDeleteFile(*this, [&](const DuckLakeDeleteFile &file) { other_files.push_back(file.file_name); });
	for (auto &compaction : compactions) {
		for (auto &file : compaction.written_files) {
			other_files.push_back(file.file_name);
		}
	}
}

void LocalTableChanges::Clear() {
	lock_guard<mutex> guard(lock);
	changes.clear();
	pending_files.clear();
	moved_files.clear();
}

bool LocalTableChanges::HasChanges() const {
	lock_guard<mutex> guard(lock);
	return !changes.empty();
}

void LocalTableChanges::CleanupFiles(DatabaseInstance &db) {
	auto &fs = FileSystem::GetFileSystem(db);
	lock_guard<mutex> guard(lock);
	for (auto &entry : changes) {
		auto &table_changes = entry.second;
		vector<string> written_files;
		table_changes.AddWrittenFiles(written_files, written_files, false);
		for (auto &file_name : written_files) {
			fs.TryRemoveFile(file_name);
		}
		table_changes.new_data_files.clear();
		table_changes.new_delete_files.clear();
		table_changes.compactions.clear();
		table_changes.compacted_files.clear();
	}
}

optional_ptr<LocalTableDataChanges> LocalTableChanges::Find(TableIndex table_id) {
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return nullptr;
	}
	return entry->second;
}

optional_ptr<const LocalTableDataChanges> LocalTableChanges::Find(TableIndex table_id) const {
	auto entry = changes.find(table_id);
	if (entry == changes.end()) {
		return nullptr;
	}
	return entry->second;
}

void LocalTableChanges::AddPendingFile(const string &path) {
	lock_guard<mutex> guard(lock);
	pending_files.push_back(path);
}

void LocalTableChanges::AddMovedFile(const string &path) {
	lock_guard<mutex> guard(lock);
	moved_files.push_back(path);
}

void LocalTableChanges::GetWrittenFiles(vector<string> &result, bool include_added_files) const {
	lock_guard<mutex> guard(lock);
	for (auto &entry : changes) {
		entry.second.AddWrittenFiles(result, result, include_added_files);
	}
	result.insert(result.end(), pending_files.begin(), pending_files.end());
	if (include_added_files) {
		result.insert(result.end(), moved_files.begin(), moved_files.end());
	}
}

bool LocalTableChanges::HasTransactionLocalInserts(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	return table_changes && table_changes->HasNewData();
}

bool LocalTableChanges::HasTransactionInlinedData(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	return table_changes && table_changes->new_inlined_data;
}

vector<DuckLakeDataFile> LocalTableChanges::GetTransactionLocalFiles(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		return vector<DuckLakeDataFile>();
	}
	return table_changes->new_data_files;
}

shared_ptr<DuckLakeInlinedData> LocalTableChanges::GetTransactionLocalInlinedData(ClientContext &context,
                                                                                  TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes || !table_changes->new_inlined_data) {
		return nullptr;
	}
	auto &inlined = *table_changes->new_inlined_data;
	auto result = make_shared_ptr<DuckLakeInlinedData>();
	result->data = make_uniq<ColumnDataCollection>(context, inlined.data->Types());
	result->data->Append(*inlined.data);
	result->row_ids = inlined.row_ids;
	return result;
}

LocalFileDropResult LocalTableChanges::TryDropTransactionLocalFile(ClientContext &context, TableIndex table_id,
                                                                   const string &path) {
	lock_guard<mutex> guard(lock);
	auto entry = Find(table_id);
	if (!entry) {
		return LocalFileDropResult::NOT_FOUND;
	}
	auto &table_changes = *entry;
	auto &table_files = table_changes.new_data_files;
	for (idx_t i = 0; i < table_files.size(); i++) {
		auto &file = table_files[i];
		if (file.file_name == path) {
			if (file.max_partial_file_snapshot.IsValid()) {
				return LocalFileDropResult::KEEPS_HISTORY;
			}
			vector<string> dropped_files;
			for (auto &del_file : file.delete_files) {
				dropped_files.push_back(del_file.file_name);
			}
			// found the file - delete it from the table list and from disk if DuckLake owns it
			if (file.created_by_ducklake) {
				dropped_files.push_back(path);
			}
			table_files.erase_at(i);
			if (table_changes.IsEmpty()) {
				// no more files remaining
				changes.erase(table_id);
			}
			DuckLakeUtil::TryRemoveFiles(FileSystem::GetFileSystem(context), dropped_files);
			return LocalFileDropResult::DROPPED;
		}
	}
	return LocalFileDropResult::NOT_FOUND;
}

void LocalTableChanges::AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (table_changes.new_data_files.empty()) {
		// If empty, just move the entire vector
		table_changes.new_data_files = std::move(files);
	} else {
		// Reserve to avoid reallocations during insertion
		table_changes.new_data_files.reserve(table_changes.new_data_files.size() + files.size());
		// Use move_iterator for efficient batch move
		table_changes.new_data_files.insert(table_changes.new_data_files.end(), std::make_move_iterator(files.begin()),
		                                    std::make_move_iterator(files.end()));
	}
}

void LocalTableChanges::AppendDeleteFiles(TableIndex table_id, const string &data_file_path,
                                          vector<DuckLakeDeleteFile> files) {
	if (files.empty()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &entry = table_changes.new_delete_files[data_file_path];
	entry.insert(entry.end(), std::make_move_iterator(files.begin()), std::make_move_iterator(files.end()));
}

//! Cast the rows to the given types, as an ALTER COLUMN TYPE does not cast the rows that are already inlined
static void CastInlinedData(ClientContext &context, DuckLakeInlinedData &inlined_data,
                            const vector<LogicalType> &new_types) {
	auto &existing_types = inlined_data.data->Types();
	if (existing_types == new_types) {
		return;
	}
	auto casted_data = DuckLakeInlinedData::CreateCollection(context, new_types);
	ColumnDataAppendState append_state;
	casted_data->InitializeAppend(append_state);
	for (auto &chunk : inlined_data.data->Chunks()) {
		DataChunk casted_chunk;
		casted_chunk.Initialize(context, new_types);
		for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
			if (existing_types[col_idx] != new_types[col_idx]) {
				VectorOperations::Cast(context, chunk.data[col_idx], casted_chunk.data[col_idx], chunk.size());
			} else {
				casted_chunk.data[col_idx].Reference(chunk.data[col_idx]);
			}
		}
		casted_chunk.SetChildCardinality(chunk.size());
		casted_data->Append(append_state, casted_chunk);
	}
	inlined_data.data = std::move(casted_data);
}

void LocalTableChanges::AppendInlinedData(ClientContext &context, TableIndex table_id,
                                          unique_ptr<DuckLakeInlinedData> new_data) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (table_changes.new_inlined_data) {
		// already exists - append
		auto &existing_data = *table_changes.new_inlined_data;
		CastInlinedData(context, existing_data, new_data->data->Types());
		existing_data.data->Append(*new_data->data);
		// merge preserved row_ids from update inlining
		existing_data.MergeRowIds(*new_data, new_data->data->Count());
		for (auto &entry : new_data->column_stats) {
			auto stats_entry = existing_data.column_stats.find(entry.first);
			if (stats_entry == existing_data.column_stats.end()) {
				throw InternalException("Missing stats when merging inlined data");
			}
			if (entry.second.type.id() == LogicalTypeId::DOUBLE) {
				// the rows inserted as FLOAT were cast to DOUBLE above
				stats_entry->second.WidenFloatBounds();
			}
			stats_entry->second.MergeStats(entry.second);
		}
	} else {
		// does not exist yet - set it
		table_changes.new_inlined_data = std::move(new_data);
	}
}

void LocalTableChanges::AddNewInlinedDeletes(TableIndex table_id, const Identifier &table_name,
                                             set<idx_t> new_deletes) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &table_deletes = table_changes.new_inlined_data_deletes;
	auto entry = table_deletes.find(table_name);
	if (entry != table_deletes.end()) {
		// merge deletes
		auto &existing_rows = entry->second->rows;
		existing_rows.insert(new_deletes.begin(), new_deletes.end());
	} else {
		auto new_data = make_uniq<DuckLakeInlinedDataDeletes>();
		new_data->rows = std::move(new_deletes);
		table_deletes.emplace(table_name, std::move(new_data));
	}
}

void LocalTableChanges::DeleteFromLocalInlinedData(ClientContext &context, DuckLakeTableEntry &table,
                                                   set<idx_t> new_deletes) {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table.GetTableId());
	if (!table_changes) {
		throw InternalException("DeleteFromLocalInlinedData called but no transaction-local data exists for table");
	}
	auto &inlined_data = *table_changes->new_inlined_data;
	auto &existing = *inlined_data.data;
	// construct a new collection from the existing data minus the deletes
	auto new_data = DuckLakeInlinedData::CreateCollection(context, existing.Types());

	idx_t base_row_id = 0;
	vector<int64_t> new_row_ids;
	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);
	for (auto &chunk : existing.Chunks()) {
		// slice out non-deleted rows
		SelectionVector sel(chunk.size());
		idx_t selected_rows = 0;

		for (idx_t r = 0; r < chunk.size(); r++) {
			idx_t position = base_row_id + r;
			if (new_deletes.find(position) != new_deletes.end()) {
				// deleted - skip
				continue;
			}
			sel.set_index(selected_rows++, r);
			new_row_ids.push_back(inlined_data.GetOutputRowId(position));
		}
		base_row_id += chunk.size();
		if (selected_rows == 0) {
			continue;
		}
		chunk.Slice(sel, selected_rows);
		new_data->Append(append_state, chunk);
	}

	if (new_data->Count() == 0) {
		table_changes->new_inlined_data.reset();
		if (table_changes->IsEmpty()) {
			changes.erase(table.GetTableId());
		}
		return;
	}

	// override the existing collection and row_ids
	inlined_data.data = std::move(new_data);
	inlined_data.row_ids = std::move(new_row_ids);
	inlined_data.outdated_stats_table = table;
}

void LocalTableChanges::SetOutdatedStatsTable(TableIndex table_id, DuckLakeTableEntry &table) {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (table_changes && table_changes->new_inlined_data && table_changes->new_inlined_data->outdated_stats_table) {
		table_changes->new_inlined_data->outdated_stats_table = table;
	}
}

void LocalTableChanges::RecomputeOutdatedStats(ClientContext &context) {
	lock_guard<mutex> guard(lock);
	for (auto &entry : changes) {
		auto &inlined_data = entry.second.new_inlined_data;
		if (!inlined_data || !inlined_data->outdated_stats_table) {
			continue;
		}
		auto &table = *inlined_data->outdated_stats_table;
		CastInlinedData(context, *inlined_data, table.GetColumns().GetColumnTypes());
		DuckLakeInlineData::RecomputeColumnStats(table, *inlined_data);
	}
}

static void RemoveFieldStats(map<FieldIndex, DuckLakeColumnStats> &column_stats, const DuckLakeFieldId &field_id) {
	column_stats.erase(field_id.GetFieldIndex());
	for (auto &child_id : field_id.Children()) {
		RemoveFieldStats(column_stats, *child_id);
	}
}

void LocalTableChanges::AddColumnToLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                    const LogicalType &new_column_type, FieldIndex new_field_index,
                                                    const Value &default_value) {
	lock_guard<mutex> guard(lock);
	auto entry = Find(table_id);
	if (!entry) {
		throw InternalException("AddColumnToLocalInlinedData called but no transaction-local data exists");
	}
	auto &table_changes = *entry;
	if (!table_changes.new_inlined_data) {
		throw InternalException("AddColumnToLocalInlinedData called but no inlined data exists");
	}

	auto &existing = *table_changes.new_inlined_data->data;

	// New types: existing + new column
	auto new_types = existing.Types();
	new_types.push_back(new_column_type);

	auto new_data = DuckLakeInlinedData::CreateCollection(context, new_types);

	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);

	bool has_default = !default_value.IsNull();

	for (auto &chunk : existing.Chunks()) {
		DataChunk new_chunk;
		new_chunk.Initialize(context, new_types);
		new_chunk.Reference(chunk);

		// New column: use default value or NULL
		auto &new_col_vector = new_chunk.data[chunk.ColumnCount()];
		if (has_default) {
			new_col_vector.Reference(default_value, count_t(chunk.size()));
		} else {
			ConstantVector::SetNull(new_col_vector, count_t(chunk.size()));
		}

		new_chunk.SetChildCardinality(chunk.size());
		new_data->Append(append_state, new_chunk);
	}

	// AddFieldsToLocalFiles adds the stats, a default that GetAddedFieldStats omits (a VARIANT) stays unknown
	if (!default_value.IsNull() && DuckLakeColumnStats(new_column_type).extra_stats) {
		table_changes.new_inlined_data->column_stats.emplace(new_field_index, DuckLakeColumnStats(new_column_type));
	}
	table_changes.new_inlined_data->data = std::move(new_data);
}

//! The path below field_id of a new field whose name the inlined rows still have
static string FindReaddedChild(const DuckLakeFieldId &field_id, const LogicalType &inlined_type,
                               const set<FieldIndex> &new_fields) {
	if (!field_id.HasChildren() || field_id.Type().id() != inlined_type.id()) {
		return string();
	}
	for (auto &member : LogicalType::GetNamedChildTypes(inlined_type)) {
		auto child = field_id.GetChildByName(member.first);
		if (!child) {
			continue;
		}
		auto &name = member.first.GetIdentifierName();
		if (new_fields.count(child->GetFieldIndex())) {
			return name;
		}
		auto result = FindReaddedChild(*child, member.second, new_fields);
		if (!result.empty()) {
			return name + "." + result;
		}
	}
	return string();
}

//! The path of a new field that the inlined rows, which are cast at the next write, still hold a dropped field under
static string FindReaddedField(const DuckLakeTableEntry &table, const set<FieldIndex> &new_fields,
                               const vector<LogicalType> &inlined_types) {
	auto &root_fields = table.GetFieldData().GetFieldIds();
	for (idx_t col_idx = 0; col_idx < root_fields.size() && col_idx < inlined_types.size(); col_idx++) {
		auto &root = *root_fields[col_idx];
		// the rows hold the default of an added column
		if (new_fields.count(root.GetFieldIndex())) {
			continue;
		}
		auto result = FindReaddedChild(root, inlined_types[col_idx], new_fields);
		if (!result.empty()) {
			return root.Name().GetIdentifierName() + "." + result;
		}
	}
	return string();
}

void LocalTableChanges::AddFieldsToLocalFiles(TableIndex table_id, const DuckLakeTableEntry &table,
                                              const set<FieldIndex> &fields) {
	lock_guard<mutex> guard(lock);
	auto entry = Find(table_id);
	if (!entry) {
		return;
	}
	for (auto &file : entry->new_data_files) {
		for (auto &field_stats : table.GetAddedFieldStats(fields, file.row_count)) {
			file.column_stats.insert(std::move(field_stats));
		}
	}
	// the inlined rows get the same stats per leaf field, which the next inlined write merges into
	if (entry->new_inlined_data) {
		auto &inlined_data = *entry->new_inlined_data;
		// the added field would read the values of the dropped one, which the stats would not cover
		auto readded = FindReaddedField(table, fields, inlined_data.data->Types());
		if (!readded.empty()) {
			throw NotImplementedException("ALTER on a table with transaction-local inlined data is not supported when "
			                              "a type change adds back field %s, commit the rows first",
			                              readded);
		}
		for (auto &field_stats : table.GetAddedFieldStats(fields, inlined_data.Count())) {
			inlined_data.column_stats.insert(std::move(field_stats));
		}
	}
}

void LocalTableChanges::RemoveColumnFromLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                         LogicalIndex removed_column_index,
                                                         const DuckLakeFieldId &field_id) {
	lock_guard<mutex> guard(lock);
	auto entry = Find(table_id);
	if (!entry) {
		throw InternalException("RemoveColumnFromLocalInlinedData called but no transaction-local data exists");
	}
	auto &table_changes = *entry;
	if (!table_changes.new_inlined_data) {
		throw InternalException("RemoveColumnFromLocalInlinedData called but no inlined data exists");
	}

	auto &existing = *table_changes.new_inlined_data->data;

	// New types: existing minus the removed column
	vector<column_t> column_ids;
	vector<LogicalType> new_types;
	for (idx_t col_idx = 0; col_idx < existing.ColumnCount(); col_idx++) {
		if (col_idx == removed_column_index.index) {
			continue;
		}
		column_ids.push_back(col_idx);
		new_types.push_back(existing.Types()[col_idx]);
	}

	auto new_data = DuckLakeInlinedData::CreateCollection(context, new_types);

	ColumnDataAppendState append_state;
	new_data->InitializeAppend(append_state);

	for (auto &chunk : existing.Chunks(column_ids)) {
		new_data->Append(append_state, chunk);
	}

	// Remove stats for the dropped field and all its children
	RemoveFieldStats(table_changes.new_inlined_data->column_stats, field_id);

	table_changes.new_inlined_data->data = std::move(new_data);
}

optional_ptr<DuckLakeInlinedDataDeletes> LocalTableChanges::GetInlinedDeletes(TableIndex table_id,
                                                                              const Identifier &table_name) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		return nullptr;
	}
	auto delete_entry = table_changes->new_inlined_data_deletes.find(table_name);
	if (delete_entry == table_changes->new_inlined_data_deletes.end()) {
		return nullptr;
	}
	return delete_entry->second.get();
}

void LocalTableChanges::AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes) {
	if (new_deletes.empty()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	if (!table_changes.new_inlined_file_deletes) {
		table_changes.new_inlined_file_deletes = make_uniq<DuckLakeInlinedFileDeletes>();
	}
	auto &file_deletes = table_changes.new_inlined_file_deletes->file_deletes[file_id];
	file_deletes.insert(new_deletes.begin(), new_deletes.end());
}

bool LocalTableChanges::AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry) {
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &compacted_files = table_changes.compacted_files;
	for (auto &source : entry.source_files) {
		if (compacted_files.count(source.file.id)) {
			return false;
		}
	}
	for (auto &source : entry.source_files) {
		compacted_files.insert(source.file.id);
	}
	table_changes.compactions.push_back(std::move(entry));
	return true;
}

set<DataFileIndex> LocalTableChanges::GetCompactedFiles(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		return set<DataFileIndex>();
	}
	return table_changes->compacted_files;
}

set<TableIndex> LocalTableChanges::GetCompactedTables() const {
	lock_guard<mutex> guard(lock);
	set<TableIndex> result;
	for (auto &entry : changes) {
		if (!entry.second.compactions.empty()) {
			result.insert(entry.first);
		}
	}
	return result;
}

bool LocalTableChanges::HasLocalDeletes(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	return table_changes && !table_changes->new_delete_files.empty();
}

bool LocalTableChanges::HasAnyLocalChanges(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	return table_changes && !table_changes->IsEmpty();
}

bool LocalTableChanges::HasLocalDeleteForFile(TableIndex table_id, const string &path) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		return false;
	}
	auto file_entry = table_changes->new_delete_files.find(path);
	if (file_entry != table_changes->new_delete_files.end() && !file_entry->second.empty()) {
		return true;
	}
	// local file deletes are stored with the file
	for (auto &file : table_changes->new_data_files) {
		if (file.file_name == path) {
			return !file.delete_files.empty();
		}
	}
	return false;
}

bool LocalTableChanges::GetLocalDeleteFile(TableIndex table_id, const string &path, DuckLakeDeleteFile &result) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	auto file_entry = table_changes->new_delete_files.find(path);
	if (file_entry == table_changes->new_delete_files.end() || file_entry->second.empty()) {
		return false;
	}
	result = file_entry->second.back();
	return true;
}

bool LocalTableChanges::GetLocalDeleteForFile(TableIndex table_id, const string &path, DuckLakeFileData &result,
                                              optional_idx &begin_snapshot) const {
	DuckLakeDeleteFile delete_file;
	if (!GetLocalDeleteFile(table_id, path, delete_file)) {
		return false;
	}
	result = DuckLakeMultiFileList::GetDeleteData(delete_file);
	begin_snapshot = delete_file.begin_snapshot;
	return true;
}

bool LocalTableChanges::HasLocalInlinedFileDeletes(TableIndex table_id) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	return table_changes && table_changes->new_inlined_file_deletes &&
	       !table_changes->new_inlined_file_deletes->file_deletes.empty();
}

void LocalTableChanges::GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id,
                                                          set<idx_t> &result) const {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes || !table_changes->new_inlined_file_deletes) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	auto &file_deletes = table_changes->new_inlined_file_deletes->file_deletes;
	auto file_entry = file_deletes.find(file_id);
	if (file_entry == file_deletes.end()) {
		return;
	}
	result.insert(file_entry->second.begin(), file_entry->second.end());
}

void LocalTableChanges::TransactionLocalDelete(ClientContext &context, TableIndex table_id,
                                               const string &data_file_path, DuckLakeDeleteFile delete_file) {
	lock_guard<mutex> guard(lock);
	auto table_changes = Find(table_id);
	if (!table_changes) {
		// LCOV_EXCL_START
		throw InternalException(
		    "Transaction local delete called for table which does not have transaction local insertions");
		// LCOV_EXCL_STOP
	}
	for (auto &file : table_changes->new_data_files) {
		if (file.file_name == data_file_path) {
			vector<string> replaced_files;
			for (auto &old_file : file.delete_files) {
				replaced_files.push_back(old_file.file_name);
			}
			file.delete_files.clear();
			file.delete_files.push_back(std::move(delete_file));
			DuckLakeUtil::TryRemoveFiles(FileSystem::GetFileSystem(context), replaced_files);
			return;
		}
	}
	throw InternalException("Failed to find matching transaction-local file for written delete file");
}

void LocalTableChanges::CleanupFiles(ClientContext &context, TableIndex table_id) {
	lock_guard<mutex> guard(lock);
	auto table_entry = changes.find(table_id);
	if (table_entry != changes.end()) {
		auto &fs = FileSystem::GetFileSystem(context);
		vector<string> data_files;
		vector<string> other_files;
		table_entry->second.AddWrittenFiles(data_files, other_files, false);
		for (auto &file_name : data_files) {
			fs.RemoveFile(file_name);
		}
		for (auto &file_name : other_files) {
			fs.TryRemoveFile(file_name);
		}
		changes.erase(table_entry);
	}
}

void LocalTableChanges::Forget(TableIndex table_id) {
	lock_guard<mutex> guard(lock);
	changes.erase(table_id);
}

void LocalTableChanges::AddDeletesToMap(ClientContext &context, vector<DuckLakeDeleteFile> new_deletes,
                                        unordered_map<string, vector<DuckLakeDeleteFile>> &table_delete_map) {
	vector<string> replaced_files;
	for (auto &file : new_deletes) {
		auto &data_file_path = file.data_file_path;
		if (data_file_path.empty()) {
			throw InternalException("Data file path needs to be set in delete");
		}
		if (file.source == DeleteFileSource::FLUSH) {
			// If we have a snapshot, this is a flushed delete file, we add it to the rooster
			table_delete_map[data_file_path].push_back(std::move(file));
		} else {
			// If not is a regular deletion
			auto existing_entry = table_delete_map.find(data_file_path);
			if (existing_entry != table_delete_map.end() && !existing_entry->second.empty()) {
				// If a file already exists we remove it
				for (auto &old_file : existing_entry->second) {
					// the committed delete file that the old file replaced is the one this commit replaces
					if (old_file.overwritten_delete_file.delete_file_id.IsValid()) {
						file.overwritten_delete_file = old_file.overwritten_delete_file;
					}
					replaced_files.push_back(old_file.file_name);
				}
				existing_entry->second.clear();
			}
			// We add the new file in
			table_delete_map[data_file_path].push_back(std::move(file));
		}
	}
	DuckLakeUtil::TryRemoveFiles(FileSystem::GetFileSystem(context), replaced_files);
}

void LocalTableChanges::AddDeletes(ClientContext &context, TableIndex table_id, vector<DuckLakeDeleteFile> files) {
	if (files.empty()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &table_changes = changes[table_id];
	auto &table_delete_map = table_changes.new_delete_files;
	LocalTableChanges::AddDeletesToMap(context, std::move(files), table_delete_map);
}

bool LocalTableChanges::HasDeleteFile(const std::function<bool(const DuckLakeDeleteFile &)> &predicate) const {
	lock_guard<mutex> guard(lock);
	bool result = false;
	for (auto &entry : changes) {
		ForEachDeleteFile(entry.second, [&](const DuckLakeDeleteFile &file) { result = result || predicate(file); });
	}
	return result;
}

bool LocalTableChanges::HasDeleteFileFor(const string &data_file_path) const {
	return HasDeleteFile([&](const DuckLakeDeleteFile &file) { return file.data_file_path == data_file_path; });
}

bool LocalTableChanges::HasDatedNewDeletes() const {
	return HasDeleteFile([](const DuckLakeDeleteFile &file) { return file.DatesNewDeletes(); });
}

bool LocalTableChanges::HasRegularDeleteFiles() const {
	return HasDeleteFile([](const DuckLakeDeleteFile &file) { return file.source == DeleteFileSource::REGULAR; });
}

void LocalTableChanges::SetDeleteCommitSnapshot(ClientContext &context, DuckLakeTransaction &transaction,
                                                idx_t commit_snapshot) {
	lock_guard<mutex> guard(lock);
	vector<reference<DuckLakeDeleteFile>> files;
	for (auto &entry : changes) {
		ForEachDeleteFile(entry.second, [&](DuckLakeDeleteFile &file) {
			if (file.DatesNewDeletes() && file.max_snapshot.GetIndex() != commit_snapshot) {
				files.push_back(file);
			}
		});
	}
	if (files.empty()) {
		return;
	}
	// a retry rewrites them before it can take its snapshot
	DeleteFileTasks tasks(context, transaction);
	for (auto &entry : files) {
		auto &file = entry.get();
		tasks.Add(file.delete_count, file.file_size_bytes,
		          [&]() { DuckLakeDeleteFileWriter::SetCommitSnapshot(context, transaction, file, commit_snapshot); });
	}
	tasks.Finish();
}

LocalTableChangeIterationHelper LocalTableChanges::Changes() const {
	return LocalTableChangeIterationHelper(lock, changes);
}

DuckLakeTransaction::DuckLakeTransaction(DuckLakeCatalog &ducklake_catalog, TransactionManager &manager,
                                         Context &context, MetaTransaction &meta_transaction)
    : Transaction(manager, context), ducklake_catalog(ducklake_catalog), db(context.GetDatabase()),
      name_at_start(ducklake_catalog.GetName()), extension_settings(DuckLakeUtil::GetExtensionSettings(context)),
      local_catalog_id(DuckLakeConstants::TRANSACTION_LOCAL_ID_START), catalog_version(0) {
	metadata_manager = DuckLakeMetadataManager::Create(*this);
	ResetMetadataView();
	schema_pins = make_uniq<DuckLakeSchemaPinState>();
	state = make_uniq<DuckLakeTransactionState>(db, ducklake_catalog.IsCommitInfoRequired(), new_name_maps,
	                                            ducklake_catalog.DataPath(), ducklake_catalog.Separator());
	start_time = timestamp_tz_t(meta_transaction.start_timestamp);
	auto client = context.TryGetClientContext();
	if (client) {
		starting_context = client->shared_from_this();
		base_context = client->base_context;
	}
}

DuckLakeTransaction::~DuckLakeTransaction() {
}

//! The query a client runs, MAXIMUM_QUERY_ID while it runs none, holds no transaction or is gone
static transaction_t RunningQuery(const weak_ptr<ClientContext> &context) {
	auto client = context.lock();
	if (!client || !client->transaction.HasActiveTransaction()) {
		return MAXIMUM_QUERY_ID;
	}
	return client->transaction.GetActiveQuery();
}

transaction_t DuckLakeTransaction::GetActiveQuery() const {
	auto query = RunningQuery(starting_context);
	// a filter query runs on a connection of its own, which is gone while the query of its base client goes on
	return query == MAXIMUM_QUERY_ID ? RunningQuery(base_context) : query;
}

shared_ptr<DuckLakeSchemaCacheEntry>
DuckLakeTransaction::PinSchemaCacheEntry(idx_t schema_version, shared_ptr<DuckLakeSchemaCacheEntry> entry) {
	if (!entry) {
		// LCOV_EXCL_START
		return entry;
		// LCOV_EXCL_STOP
	}
	return schema_pins->Pin(GetActiveQuery(), schema_version, std::move(entry));
}

shared_ptr<DuckLakeSchemaCacheEntry> DuckLakeTransaction::GetQuerySchemaCacheEntry(idx_t schema_version) {
	return schema_pins->GetQueryEntry(GetActiveQuery(), schema_version);
}

void DuckLakeTransaction::ClearSchemaCachePins() {
	schema_pins->Clear();
}

const LocalTableChanges &DuckLakeTransaction::GetLocalChanges() const {
	return state->local_changes;
}

void DuckLakeTransaction::Start() {
}

void DuckLakeTransaction::UndoConfigOptions() {
	for (auto it = config_option_undo.rbegin(); it != config_option_undo.rend(); ++it) {
		ducklake_catalog.UndoConfigOption(*it);
	}
	config_option_undo.clear();
}

void DuckLakeTransaction::Commit(ClientContext &context) {
	for (auto &entry : state->picks_in_flight) {
		if (entry.second > 0) {
			// a call of the function began to run in this transaction and was not recorded
			auto function_name = entry.first;
			Rollback();
			throw TransactionException(
			    "Cannot commit: %s ended with an error in this transaction, which was rolled back", function_name);
		}
	}
	if (connection) {
		GetConnection();
	}
	if (!expiry_filters.empty() && !ExpiresSnapshotsOnCommit()) {
		try {
			lock_guard<mutex> guard(snapshot_tag_lock);
			for (auto &filter : expiry_filters) {
				ExpireSnapshotsNow(filter);
			}
		} catch (...) {
			// the other changes of the transaction are not committed yet
			Rollback();
			throw;
		}
	}
	try {
		if (ChangesMade() || !ConfigOptionLockSql().empty()) {
			FlushChanges(context);
		} else if (!state->flushed_inlined_tables.empty() && !ducklake_catalog.OnBranch()) {
			// flushes of only empty inlined tables drop the superseded tables, which a branch leaves to main
			GetConnection().Commit();
			DropEmptySupersededInlinedTablesClientSide();
		} else if (connection) {
			if (ducklake_catalog.OnBranch() && !IsReadOnly()) {
				// a write statement that staged nothing sends no batch, so no commit attempt checks its branch
				VerifyBranchWrites();
				if (metadata_manager->CommitsEachStatement()) {
					VerifyAttachedChain();
				}
			}
			try {
				connection->Commit();
			} catch (std::exception &ex) {
				ErrorData error(ex);
				error.Throw(GetMetadataManager().CommitErrorHint(error.Message()));
			}
		}
	} catch (...) {
		// a failed commit never reaches Rollback - the transaction manager only reports the error
		if (!IsPublished()) {
			UndoConfigOptions();
		}
		ClearMaintenanceChanges();
		throw;
	}
	if (ExpiredSnapshotsInMetadataTransaction() && !ExpiresSnapshotsOnCommit()) {
		DeleteUnreachableInlinedRowsAfterCommit();
	}
	if (!state->unlisted_file_deletions.empty()) {
		RunPostCommitCleanup([&]() { metadata_manager->DeleteUnlistedFileDeletions(state->unlisted_file_deletions); });
	}
	ClearMaintenanceChanges();
	if (rewrote_config_options) {
		// the retried commit wrote its options last, also where another transaction set them meanwhile
		for (auto &change : config_option_undo) {
			if (change.reset) {
				ducklake_catalog.ResetConfigOption(change.option);
			} else {
				ducklake_catalog.SetConfigOption(change.option);
			}
		}
		rewrote_config_options = false;
	}
	FlushNameMapCacheInvalidations();
	connection.reset();
	state->local_changes.Clear();
	config_option_undo.clear();
	SetRequiresNewInlinedTable(false);
	ClearSchemaCachePins();
}

void DuckLakeTransaction::Rollback() {
	UndoConfigOptions();
	ClearMaintenanceChanges();
	if (connection) {
		// rollback any changes made to the metadata catalog
		try {
			if (connection->HasActiveTransaction()) {
				connection->Rollback();
			}
		} catch (std::exception &) {
			// nothing references the written files, so they are removed also when the rollback fails
			connection.reset();
			try {
				state->CleanupFiles();
			} catch (std::exception &) { // NOLINT
			}
			throw;
		}
		connection.reset();
	}
	state->CleanupFiles();
	state->local_changes.Clear();
	state->new_snapshot_tags.clear();
	state->dropped_snapshot_tags.clear();
	state->expired_snapshot_tags.clear();
	state->new_branches.clear();
	state->dropped_branches.clear();
	state->reset_branch_heads.clear();
	state->merged_branches.clear();
	state->merge_calls.clear();
	state->rebased_branches.clear();
	state->picked_commits.clear();
	state->picks_in_flight.clear();
	state->keeps_merged_branch = false;
	pending_name_map_cache_invalidations.clear();
	SetRequiresNewInlinedTable(false);
	ClearSchemaCachePins();
	catalog_created = false;
	catalog_migrated = false;
}

unique_ptr<Connection> DuckLakeTransaction::NewMetadataConnection() {
	auto result = make_uniq<Connection>(db);
	result->context->GetContext().GetRegisteredState().GetOrCreate<DuckLakeInternalConnectionState>(
	    DuckLakeInternalConnectionState::KEY);
	DuckLakeUtil::ApplyExtensionSettings(extension_settings, *result->context);
	if (!metadata_manager->IsRemote()) {
		DuckLakeUtil::ResetExtensionSettings(*result->context, ducklake_catalog.MetadataProfile().reset_settings);
		// set the search path to the metadata catalog
		auto &client_data = ClientData::Get(*result->context);
		// ensure we are only looking in the ducklake catalog schema during querying
		CatalogSearchEntry metadata_entry(ducklake_catalog.MetadataDatabaseName(),
		                                  ducklake_catalog.MetadataSchemaName());
		if (metadata_entry.GetSchema().empty()) {
			metadata_entry.SetSchema("main");
		}
		client_data.catalog_search_path->Set(metadata_entry, CatalogSetPathType::SET_DIRECTLY);
	}

	// set max error reporting to 0 so that during error reporting we don't traverse other schemas / catalogs
	Settings::Set<CatalogErrorMaxSchemasSetting>(*result->context, SetScope::SESSION, Value::UBIGINT(0));
	// metadata queries rely on ascending ORDER BY, which a global SET default_order would change
	Settings::Set<DefaultOrderSetting>(*result->context, SetScope::SESSION, Value("ASC"));
	// commit retries read the errors of metadata queries, which a global SET errors_as_json would turn into JSON
	Settings::Set<ErrorsAsJSONSetting>(*result->context, SetScope::SESSION, Value::BOOLEAN(false));
	// metadata queries compare text byte for byte, which a global SET default_collation would change
	Settings::Set<DefaultCollationSetting>(*result->context, SetScope::SESSION, Value(""));
	return result;
}

Connection &DuckLakeTransaction::GetConnection() {
	lock_guard<mutex> lock(connection_lock);
	if (!connection) {
		connection = NewMetadataConnection();
		BeginMetadataTransaction();
	} else if (metadata_transaction_released) {
		BeginMetadataTransaction();
	}
	return *connection;
}

void DuckLakeTransaction::BeginMetadataTransaction() {
	connection->BeginTransaction();
	connection->context->transaction.SetInvalidationPolicy(
	    TransactionInvalidationPolicy::SYNTACTIC_ERRORS_DO_NOT_INVALIDATE);
	metadata_transaction_released = false;
}

void DuckLakeTransaction::RestartMetadataTransaction() {
	ResetMetadataView();
	connection->BeginTransaction();
}

void DuckLakeTransaction::ReleaseMetadataTransaction() {
	lock_guard<mutex> guard(snapshot_lock);
	lock_guard<mutex> lock(connection_lock);
	if (connection && connection->HasActiveTransaction()) {
		connection->Commit();
		metadata_transaction_released = true;
		metadata_transaction_ever_released = true;
		ResetMetadataView();
	}
}

map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> &DuckLakeTransaction::GetNewMacroMap(const CatalogType type) const {
	switch (type) {
	case CatalogType::MACRO_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return state->new_scalar_macros;
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return state->new_table_macros;
	default:
		throw InternalException("Unsupported catalog type for GetNewMacroMap");
	}
}

bool DuckLakeTransaction::ChangesMade() const {
	return ChangesMadeBesidesExpiry() || ExpiresSnapshotsOnCommit();
}

bool DuckLakeTransaction::HasPendingWrites() {
	lock_guard<mutex> guard(maintenance_lock);
	return ChangesMade() || !config_option_undo.empty() || !expiry_filters.empty() || expired_in_metadata_transaction ||
	       !cleaned_up_files.empty() || !state->flushed_inlined_tables.empty() ||
	       !state->unlisted_file_deletions.empty();
}

bool DuckLakeTransaction::SupportsBranches() const {
	return ducklake_catalog.SupportsBranching() || metadata_manager->IsRemote();
}

bool DuckLakeTransaction::SupportsBranchWrites() const {
	// a transaction of several statements that shows concurrent commits runs one read at several states
	return !metadata_manager->ShowsConcurrentCommits() || metadata_manager->CommitsEachStatement();
}

void DuckLakeTransaction::ThrowUnsupportedBranchWrites() const {
	ducklake_catalog.ThrowUnsupportedOnBranch(
	    "writes while its metadata catalog reads at READ COMMITTED",
	    "attach the branch with a METADATA_CATALOG of its own and no META_ISOLATION_LEVEL to write it");
}

void DuckLakeTransaction::VerifyBranchWrites(optional_ptr<bool> check_failed) const {
	// the metadata catalog can be detached or attached again under the attach of the branch
	if (!SupportsBranchWrites()) {
		if (check_failed) {
			*check_failed = true;
		}
		ThrowUnsupportedBranchWrites();
	}
}

void DuckLakeTransaction::ThrowBranchFlushNotAlone() const {
	ducklake_catalog.ThrowUnsupportedOnBranch(
	    "flushing inlined data together with other reads or changes of the same transaction",
	    "run ducklake_flush_inlined_data in a transaction of its own");
}

bool DuckLakeTransaction::HasNewNameMaps() const {
	lock_guard<mutex> guard(name_map_lock);
	return !new_name_maps.name_maps.empty();
}

bool DuckLakeTransaction::ChangesMadeBesidesExpiry() const {
	return CommitChangesMade() || !state->merged_branches.empty() || !state->rebased_branches.empty();
}

bool DuckLakeTransaction::CommitChangesMade() const {
	return state->SchemaChangesMade() || state->local_changes.HasChanges() || !state->dropped_files.empty() ||
	       HasNewNameMaps() || !state->new_snapshot_tags.empty() || !state->dropped_snapshot_tags.empty() ||
	       !state->new_branches.empty() || !state->dropped_branches.empty() || metadata_manager->HasPendingChanges();
}

bool DuckLakeTransaction::ChangesMadeBesidesMerges() const {
	return CommitChangesMade() || ExpiresSnapshotsOnCommit() || !config_option_undo.empty() || metadata_written ||
	       removed_scheduled_files || HasPickedCommits();
}

void DuckLakeTransaction::KeepMergedBranch() {
	lock_guard<mutex> guard(snapshot_tag_lock);
	state->keeps_merged_branch = true;
}

bool DuckLakeTransaction::ExpiresSnapshotsOnCommit() const {
	// a commit that expires is ordered with the commits that tag snapshots by its snapshot id
	return !expiry_filters.empty() && ducklake_catalog.SupportsSnapshotTags();
}

bool DuckLakeTransaction::SchemaChangesMade() const {
	return state->SchemaChangesMade();
}

void DuckLakeTransaction::DeferNameMapCacheInvalidation(MappingIndex mapping_id) {
	pending_name_map_cache_invalidations.push_back(mapping_id);
}

void DuckLakeTransaction::FlushNameMapCacheInvalidations() {
	for (auto &mapping_id : pending_name_map_cache_invalidations) {
		ducklake_catalog.InvalidateNameMapCache(mapping_id);
	}
	pending_name_map_cache_invalidations.clear();
}

static void GetTransactionTableChanges(CatalogEntry &table_entry, TransactionChangeInformation &changes) {
	for (auto &table_ref : DuckLakeCatalogSet::EntryChain<DuckLakeTableEntry>(table_entry)) {
		auto &table = table_ref.get();
		switch (table.GetLocalChange().type) {
		case LocalChangeType::SET_PARTITION_KEY:
		case LocalChangeType::SET_NULL:
		case LocalChangeType::DROP_NULL:
		case LocalChangeType::RENAME_COLUMN:
		case LocalChangeType::ADD_COLUMN:
		case LocalChangeType::REMOVE_COLUMN:
		case LocalChangeType::CHANGE_COLUMN_TYPE:
		case LocalChangeType::SET_DEFAULT: {
			// this table was altered in a way that modifies the ducklake_schema_versions
			auto table_id = table.GetTableId();
			// don't report transaction-local tables yet - these will get added later on
			if (!IsTransactionLocal(table_id)) {
				changes.altered_tables.insert(table_id);
				changes.altered_tables_with_schema_version_changes.insert(table_id);
				if (table.GetLocalChange().type == LocalChangeType::SET_NULL) {
					changes.tables_set_not_null.insert(table_id);
				}
			}
			break;
		}
		case LocalChangeType::SET_COMMENT:
		case LocalChangeType::SET_COLUMN_COMMENT:
		case LocalChangeType::SET_SORT_KEY: {
			// this table was altered, but not in a way that would break the ability to compact across files (same
			// ducklake_schema_versions)
			auto table_id = table.GetTableId();
			// don't report transaction-local tables yet - these will get added later on
			if (!IsTransactionLocal(table_id)) {
				changes.altered_tables.insert(table_id);
			}
			break;
		}
		// LCOV_EXCL_START
		case LocalChangeType::NONE:
		// LCOV_EXCL_STOP
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			// write any new tables that we created
			auto &schema = table.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_tables[schema.PathKey()].insert(table);
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change in GetTransactionTableChanges");
		}
	}
}

static void GetTransactionViewChanges(CatalogEntry &view_entry, TransactionChangeInformation &changes) {
	for (auto &view_ref : DuckLakeCatalogSet::EntryChain<DuckLakeViewEntry>(view_entry)) {
		auto &view = view_ref.get();
		switch (view.GetLocalChange().type) {
		case LocalChangeType::SET_COMMENT:
		case LocalChangeType::SET_COLUMN_COMMENT: {
			auto view_id = view.GetViewId();
			// don't report transaction-local views yet - these will get added later on
			if (!IsTransactionLocal(view_id)) {
				changes.altered_views.insert(view_id);
			}
			break;
		}
		// LCOV_EXCL_START
		case LocalChangeType::NONE:
		// LCOV_EXCL_STOP
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			// write any new view that we created
			auto &schema = view.ParentSchema().Cast<DuckLakeSchemaEntry>();
			changes.created_tables[schema.PathKey()].insert(view);
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change in GetTransactionTableChanges");
		}
	}
}

static void AddCreatedMacros(const map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> &new_macros,
                             case_insensitive_map_t<reference_set_t<CatalogEntry>> &created_macros) {
	for (auto &schema_entry : new_macros) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			auto &macro = *entry.second;
			auto &schema = macro.ParentSchema().Cast<DuckLakeSchemaEntry>();
			created_macros[schema.PathKey()].insert(macro);
		}
	}
}

TransactionChangeInformation DuckLakeTransaction::GetTransactionChanges() const {
	TransactionChangeInformation changes;
	changes.dropped_tables = state->dropped_tables;
	changes.dropped_views = state->dropped_views;
	changes.dropped_scalar_macros = state->dropped_scalar_macros;
	changes.dropped_table_macros = state->dropped_table_macros;
	changes.dropped_schemas = state->dropped_schemas;
	if (state->new_schemas) {
		for (auto &entry : state->new_schemas->GetEntries()) {
			auto &schema_entry = entry.second->Cast<DuckLakeSchemaEntry>();
			changes.created_schemas.insert(
			    make_pair(schema_entry.PathKey(), reference<DuckLakeSchemaEntry>(schema_entry)));
		}
	}
	AddCreatedMacros(state->new_scalar_macros, changes.created_scalar_macros);
	AddCreatedMacros(state->new_table_macros, changes.created_table_macros);
	for (auto &schema_entry : state->new_tables) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			switch (entry.second->type) {
			case CatalogType::TABLE_ENTRY:
				GetTransactionTableChanges(*entry.second, changes);
				break;
			case CatalogType::VIEW_ENTRY:
				GetTransactionViewChanges(*entry.second, changes);
				break;
			default:
				throw InternalException("Unsupported type found in new_tables");
			}
		}
	}
	state->AddDataChanges(changes);
	for (auto &tag : state->new_snapshot_tags) {
		changes.created_snapshot_tags.insert(tag.first);
	}
	for (auto &tag : state->dropped_snapshot_tags) {
		changes.dropped_snapshot_tags.insert(tag.first);
	}
	for (auto &branch : state->new_branches) {
		changes.created_branches.insert(branch.name);
	}
	for (auto &branch : state->dropped_branches) {
		changes.dropped_branches.insert(branch.name);
	}
	for (auto &branch : state->merged_branches) {
		changes.merged_branches.insert(branch.name);
		if (state->keeps_merged_branch) {
			// the name goes to a new row, a compaction beside the merge conflicts with it as with any creation
			changes.created_branches.insert(branch.name);
		}
	}
	for (const auto &call : state->merge_calls) {
		// the snapshot of a merge records the tables of its answers, by answer
		for (const auto &answer : call.second.answers) {
			auto &resolved = answer.second == DuckLakeMergeAnswer::MAIN ? changes.tables_resolved_main
			                                                            : changes.tables_resolved_both;
			resolved.insert(answer.first);
		}
	}
	for (auto &branch : state->rebased_branches) {
		// a rebase ends the row of the branch and gives its name to a new row
		changes.created_branches.insert(branch.name);
		changes.dropped_branches.insert(branch.name);
	}
	return changes;
}

// DuckLakeCommitState is defined in storage/ducklake_commit_state.hpp

void DuckLakeTransaction::AddTableChanges(TableIndex table_id, const LocalTableDataChanges &table_changes,
                                          TransactionChangeInformation &changes) {
	bool inserted_data = false;
	bool flushed_inline_data = false;
	bool deleted_data = !table_changes.new_delete_files.empty();
	for (auto &file : table_changes.new_data_files) {
		if (!file.begin_snapshot.IsValid()) {
			inserted_data = true;
			continue;
		}
		flushed_inline_data = true;
		for (auto &delete_file : file.delete_files) {
			// deleting flushed rows deletes committed rows
			deleted_data |= delete_file.source == DeleteFileSource::REGULAR;
		}
	}

	if (inserted_data) {
		changes.tables_inserted_into.insert(table_id);
	}
	if (flushed_inline_data) {
		changes.tables_flushed_inlined.insert(table_id);
	}
	if (table_changes.new_inlined_data) {
		changes.tables_inserted_inlined.insert(table_id);
	}
	if (deleted_data) {
		changes.tables_deleted_from.insert(table_id);
	}
	if (!table_changes.new_inlined_data_deletes.empty() || table_changes.new_inlined_file_deletes) {
		changes.tables_deleted_inlined.insert(table_id);
	}
	for (auto &compaction : table_changes.compactions) {
		switch (compaction.type) {
		case CompactionType::MERGE_ADJACENT_TABLES:
			changes.tables_merge_adjacent.insert(table_id);
			break;
		case CompactionType::REWRITE_DELETES:
			changes.tables_rewrite_delete.insert(table_id);
			break;
		default:
			throw InternalException("Unknown compaction type");
		}
	}
}

DuckLakePartitionInfo DuckLakeTransaction::GetNewPartitionKey(DuckLakeCommitState &commit_state,
                                                              DuckLakeTableEntry &table) {
	DuckLakePartitionInfo partition_key;
	partition_key.table_id = commit_state.GetTableId(table);
	if (IsTransactionLocal(partition_key.table_id.index)) {
		throw InternalException("Trying to write partition with transaction local table-id");
	}
	// insert the new partition data
	auto partition_data = table.GetPartitionData();
	if (!partition_data) {
		// dropping partition data - insert the empty partition key data for this table
		// LCOV_EXCL_START
		return partition_key;
		// LCOV_EXCL_STOP
	}
	// key the remap off the original transaction-local id: a previous failed commit attempt may have
	// already overwritten partition_id, while data files still reference the transaction-local id
	auto local_partition_id = partition_data->local_partition_id.IsValid()
	                              ? partition_data->local_partition_id.GetIndex()
	                              : partition_data->partition_id;
	auto partition_id = commit_state.TakeCatalogId();
	partition_key.id = partition_id;
	partition_data->partition_id = partition_id;
	for (auto &field : partition_data->fields) {
		DuckLakePartitionFieldInfo partition_field;
		partition_field.partition_key_index = field.partition_key_index;
		partition_field.field_id = field.field_id;
		partition_field.transform = DuckLakePartitionUtils::TransformToString(field.transform);
		partition_key.fields.push_back(std::move(partition_field));
	}
	commit_state.committed_partition_ids[local_partition_id] = partition_id;
	return partition_key;
}

DuckLakeSortInfo DuckLakeTransaction::GetNewSortKey(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table) {
	DuckLakeSortInfo sort_key;
	sort_key.table_id = commit_state.GetTableId(table);
	if (IsTransactionLocal(sort_key.table_id.index)) {
		throw InternalException("Trying to write sort with transaction local table-id");
	}

	// insert the new sort data
	auto sort_data = table.GetSortData();
	if (!sort_data) {
		// dropping sort data - insert the empty sort key data for this table
		return sort_key;
	}

	auto sort_id = commit_state.TakeCatalogId();
	sort_key.id = sort_id;
	sort_data->sort_id = sort_id;
	sort_key.fields = sort_data->fields;

	return sort_key;
}

vector<DuckLakeColumnInfo> DuckLakeTableEntry::GetTableColumns() const {
	vector<DuckLakeColumnInfo> result;
	auto not_null_fields = GetNotNullFields();
	for (auto &col : GetColumns().Logical()) {
		auto col_info = DuckLakeTableEntry::ConvertColumn(col.GetName(), col.GetType(), GetFieldId(col.Physical()));
		if (not_null_fields.count(col.GetName())) {
			// no null values allowed in this field
			col_info.nulls_allowed = false;
		}
		result.push_back(std::move(col_info));
	}
	return result;
}

DuckLakeTableInfo DuckLakeTableEntry::GetTableInfo() const {
	auto &schema = ParentSchema().Cast<DuckLakeSchemaEntry>();
	DuckLakeTableInfo table_entry;
	table_entry.id = GetTableId();
	table_entry.uuid = GetTableUUID();
	table_entry.schema_id = schema.GetSchemaId();
	table_entry.name = name;
	table_entry.path = DataPath();
	return table_entry;
}

DuckLakeTableInfo DuckLakeTransaction::GetNewTable(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table) {
	auto table_entry = table.GetTableInfo();
	auto original_id = table_entry.id;
	bool is_new_table;
	if (IsTransactionLocal(original_id.index)) {
		table_entry.id = TableIndex(commit_state.TakeCatalogId());
		commit_state.AddNewEntry(table, table_entry.id.index);
		is_new_table = true;
	} else {
		// this table already has an id - keep it
		// this happens if e.g. this table is renamed
		table_entry.id = original_id;
		is_new_table = false;
	}
	commit_state.RemapIdentifier(table_entry.schema_id);
	if (is_new_table) {
		// if this is a new table - write the columns
		table_entry.columns = table.GetTableColumns();
	}
	return table_entry;
}

DuckLakeViewInfo DuckLakeTransaction::GetNewView(DuckLakeCommitState &commit_state, DuckLakeViewEntry &view) {
	auto &schema = view.ParentSchema().Cast<DuckLakeSchemaEntry>();
	DuckLakeViewInfo view_entry;
	auto original_id = view.GetViewId();
	if (IsTransactionLocal(original_id.index)) {
		view_entry.id = TableIndex(commit_state.TakeCatalogId());
		commit_state.AddNewEntry(view, view_entry.id.index);
	} else {
		// this view already has an id - keep it
		// this happens if e.g. this view is renamed
		view_entry.id = original_id;
	}
	view_entry.uuid = view.GetViewUUID();
	view_entry.schema_id = commit_state.GetSchemaId(schema);
	view_entry.name = view.name;
	view_entry.dialect = view.GetDialect();
	view_entry.sql = view.GetQuerySQL();
	view_entry.column_aliases = view.aliases;
	return view_entry;
}

DuckLakeGlobalStatsInfo DuckLakeTransaction::ConvertNewGlobalStats(TableIndex table_id,
                                                                   const DuckLakeNewGlobalStats &new_global_stats) {
	DuckLakeGlobalStatsInfo stats;
	stats.table_id = table_id;

	stats.initialized = new_global_stats.initialized;
	stats.stats_row_exists = new_global_stats.stats_row_exists;
	stats.row_id_base = new_global_stats.row_id_base;
	auto &new_stats = new_global_stats.stats;
	for (auto &entry : new_stats.column_stats) {
		DuckLakeGlobalColumnStatsInfo col_stats;
		col_stats.column_id = entry.first;
		auto &column_stats = entry.second;
		col_stats.has_contains_null = column_stats.has_null_count;
		if (column_stats.has_null_count) {
			col_stats.contains_null = column_stats.null_count > 0;
		}
		col_stats.has_contains_nan = column_stats.has_contains_nan;
		if (column_stats.has_contains_nan) {
			col_stats.contains_nan = column_stats.contains_nan;
		}
		col_stats.has_min = column_stats.has_min;
		if (column_stats.has_min) {
			col_stats.min_val = column_stats.min;
		}
		col_stats.has_max = column_stats.has_max;
		if (column_stats.has_max) {
			col_stats.max_val = column_stats.max;
		}
		col_stats.min_is_exact = column_stats.EffectiveMinIsExact();
		col_stats.max_is_exact = column_stats.EffectiveMaxIsExact();
		// extra statistics cannot be stored as unknown, so unknown ones are left out
		if (column_stats.extra_stats && !column_stats.ExtraStatsUnknown()) {
			col_stats.has_extra_stats = column_stats.extra_stats->TrySerialize(col_stats.extra_stats);
		} else {
			col_stats.has_extra_stats = false;
		}
		stats.column_stats.push_back(std::move(col_stats));
	}
	stats.record_count = new_stats.record_count;
	stats.record_count_unknown = new_stats.record_count_unknown;
	stats.next_row_id = new_stats.next_row_id;
	stats.table_size_bytes = new_stats.table_size_bytes;
	return stats;
}

DuckLakeColumnStatsInfo DuckLakeColumnStatsInfo::FromColumnStats(FieldIndex field_id,
                                                                 const DuckLakeColumnStats &stats) {
	DuckLakeColumnStatsInfo column_stats;
	column_stats.column_id = field_id;
	column_stats.min_val = stats.has_min ? DuckLakeUtil::StatsToString(stats.min) : "NULL";
	column_stats.max_val = stats.has_max ? DuckLakeUtil::StatsToString(stats.max) : "NULL";
	column_stats.min_is_exact = stats.has_min ? DuckLakeUtil::BoolLiteral(stats.EffectiveMinIsExact()) : "NULL";
	column_stats.max_is_exact = stats.has_max ? DuckLakeUtil::BoolLiteral(stats.EffectiveMaxIsExact()) : "NULL";
	column_stats.column_size_bytes = to_string(stats.column_size_bytes);
	if (stats.has_null_count && stats.has_num_values) {
		// value_count should be the count of non-null values: num_values - null_count
		// Validate that null_count doesn't exceed num_values to prevent underflow
		if (stats.null_count > stats.num_values) {
			// Invalid stats - null_count can't exceed total values
			column_stats.value_count = "NULL";
			column_stats.null_count = "NULL";
		} else {
			column_stats.value_count = to_string(stats.num_values - stats.null_count);
			column_stats.null_count = to_string(stats.null_count);
		}
	} else {
		column_stats.value_count = "NULL";
		column_stats.null_count = "NULL";
	}
	if (stats.has_contains_nan) {
		column_stats.contains_nan = DuckLakeUtil::BoolLiteral(stats.contains_nan);
	} else {
		column_stats.contains_nan = "NULL";
	}
	column_stats.extra_stats = "NULL";
	if (stats.extra_stats) {
		stats.extra_stats->Serialize(column_stats);
	}
	return column_stats;
}

DuckLakeFileInfo DuckLakeTransaction::BuildDataFileInfo(const DuckLakeDataFile &file, DuckLakeCommitState &commit_state,
                                                        TableIndex table_id, optional_idx row_id_start) {
	DuckLakeFileInfo data_file;
	data_file.id = DataFileIndex(commit_state.TakeFileId());
	data_file.table_id = table_id;
	data_file.file_name = file.file_name;
	data_file.row_count = file.row_count;
	data_file.file_size_bytes = file.file_size_bytes;
	data_file.footer_size = file.footer_size;
	data_file.row_group_count = file.row_group_count;
	data_file.partition_id = file.partition_id;
	data_file.encryption_key = file.encryption_key;
	data_file.row_id_start = row_id_start;
	data_file.mapping_id = file.mapping_id;
	data_file.begin_snapshot = file.begin_snapshot;
	data_file.max_partial_file_snapshot = file.max_partial_file_snapshot;
	data_file.column_stats = file.column_stats;
	data_file.rehomed_deletions = file.rehomed_deletions;
	data_file.partition_values = file.partition_values;
	return data_file;
}

DuckLakeDeleteFileInfo DuckLakeTransaction::GetNewDeleteFile(TableIndex table_id, DuckLakeCommitState &commit_state,
                                                             const DuckLakeDeleteFile &file) {
	DuckLakeDeleteFileInfo delete_file;
	delete_file.id = DataFileIndex(commit_state.TakeFileId());
	delete_file.table_id = table_id;
	delete_file.data_file_id = file.data_file_id;
	delete_file.path = file.file_name;
	delete_file.format = file.format;
	delete_file.delete_count = file.delete_count;
	delete_file.file_size_bytes = file.file_size_bytes;
	delete_file.footer_size = file.footer_size;
	delete_file.row_group_count = file.row_group_count;
	delete_file.encryption_key = file.encryption_key;
	delete_file.begin_snapshot = file.begin_snapshot;
	delete_file.max_snapshot = file.max_snapshot;
	return delete_file;
}

bool DuckLakeTransaction::RetryOnError(const string &original_message) {
	auto message = StringUtil::Lower(original_message);
	// retry on primary key errors
	if (StringUtil::Contains(message, "primary key") || StringUtil::Contains(message, "unique")) {
		return true;
	}
	// retry on conflicts
	if (StringUtil::Contains(message, "conflict")) {
		return true;
	}
	// retry on concurrent access
	if (StringUtil::Contains(message, "concurrent")) {
		return true;
	}
	return false;
}

DuckLakeRetryConfig DuckLakeRetryConfig::FromContext(ClientContext &context) {
	DuckLakeRetryConfig config;
	context.TryGetCurrentSetting("ducklake_max_retry_count", config.max_retry_count);
	context.TryGetCurrentSetting("ducklake_retry_wait_ms", config.retry_wait_ms);
	context.TryGetCurrentSetting("ducklake_retry_backoff", config.retry_backoff);
	return config;
}

idx_t DuckLakeRetryConfig::WaitMs(idx_t attempt, idx_t remaining_ms, double multiplier) const {
	static constexpr idx_t MAX_WAIT_MS = 60000;
	auto wait_ms = (double)retry_wait_ms * multiplier * pow(retry_backoff, (double)attempt);
	return (idx_t)ClampValue<double>(wait_ms, 0.0, (double)MinValue(remaining_ms, MAX_WAIT_MS));
}

void DuckLakeTransaction::FlushChanges(ClientContext &context) {
	if (!ChangesMade() && ConfigOptionLockSql().empty()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	// every attempt of a commit checks the chain of the attached branch itself
	branch_checked_query = GetActiveQuery();
	bool rebases = !state->rebased_branches.empty();
	const auto &replayed_branches = rebases ? state->rebased_branches : state->merged_branches;
	if (!replayed_branches.empty() && ChangesMadeBesidesMerges()) {
		// a failed commit never reaches the rollback, so the files of the refused transaction go here
		CleanupFiles();
		auto verb = DuckLakeBranchMerge::Verb(rebases);
		throw InvalidInputException("Cannot %s branch \"%s\", a branch is %sd in a transaction of its own", verb,
		                            replayed_branches[0].name, verb);
	}
	state->local_changes.RecomputeOutdatedStats(context);
	auto retry_config = DuckLakeRetryConfig::FromContext(context);
	auto transaction_changes = GetTransactionChanges();
	if (ducklake_catalog.OnBranch()) {
		// a commit on a branch writes data, name maps and snapshot tags, flushes, compacts or expires, and nothing else
		bool holds_flush = HoldsBranchFlush();
		bool flushed_nothing = GetFlushedInlinedTables().empty() && GetFlushedInlinedFileDeletions().empty();
		bool data_changes_alone = transaction_changes.OnlyWritesData(holds_flush) && (holds_flush || flushed_nothing) &&
		                          ConfigOptionLockSql().empty();
		// a commit of a REST client on a branch carries files alone
		bool client_inlines = FilesOwnedByClient() && (!transaction_changes.tables_inserted_inlined.empty() ||
		                                               !transaction_changes.tables_deleted_inlined.empty());
		if (!data_changes_alone || client_inlines) {
			CleanupFiles();
			ducklake_catalog.ThrowUnsupportedOnBranch("this change");
		}
		if (holds_flush) {
			// a transaction that flushes on a branch commits its flush alone
			bool flush_alone = transaction_changes.tables_inserted_into.empty() &&
			                   transaction_changes.tables_inserted_inlined.empty() &&
			                   transaction_changes.tables_deleted_inlined.empty() &&
			                   transaction_changes.tables_merge_adjacent.empty() &&
			                   transaction_changes.tables_rewrite_delete.empty() &&
			                   transaction_changes.created_snapshot_tags.empty() &&
			                   transaction_changes.dropped_snapshot_tags.empty() && !HasDroppedFiles() &&
			                   !HasNewNameMaps() && !state->local_changes.HasRegularDeleteFiles() &&
			                   !ExpiresSnapshotsOnCommit();
			if (!flush_alone) {
				CleanupFiles();
				ThrowBranchFlushNotAlone();
			}
		}
	}
	// deleted rows may be the values a commit found, also a concurrent one
	auto forget_columns_with_values = [&]() {
		ducklake_catalog.ForgetColumnsWithValues(transaction_changes.tables_deleted_from);
		ducklake_catalog.ForgetColumnsWithValues(transaction_changes.tables_deleted_inlined);
		ducklake_catalog.ForgetColumnsWithValues(transaction_changes.altered_tables);
		ducklake_catalog.ForgetColumnsWithValues(transaction_changes.dropped_tables);
	};
	forget_columns_with_values();
	if (metadata_manager->CanSkipSnapshotFetch(transaction_changes)) {
		lock_guard<mutex> guard(snapshot_lock);
		auto transaction_snapshot = snapshot ? *snapshot : DuckLakeSnapshot();
		metadata_manager->FlushChangesServerSide(context, *this, transaction_snapshot, transaction_changes,
		                                         retry_config);
	} else {
		auto transaction_snapshot = GetSnapshot();
		if (metadata_manager->ExecuteRetrialsServerSide()) {
			metadata_manager->FlushChangesServerSide(context, *this, transaction_snapshot, transaction_changes,
			                                         retry_config);
		} else {
			RunCommitLoop(context, transaction_snapshot, transaction_changes, retry_config);
		}
	}
	forget_columns_with_values();
}

void DuckLakeTransaction::VerifyAttachedChain(optional_ptr<bool> check_failed) {
	auto branches = metadata_manager->LoadBranches();
	try {
		ducklake_catalog.VerifyAttachedChain(branches);
	} catch (...) {
		if (check_failed) {
			*check_failed = true;
		}
		throw;
	}
}

void DuckLakeTransaction::CleanupFiles() {
	state->CleanupFiles();
}

void DuckLakeTransaction::SetFilesOwnedByClient() {
	state->files_owned_by_client = true;
}

bool DuckLakeTransaction::FilesOwnedByClient() const {
	return state->files_owned_by_client;
}

DuckLakeCommitOutcome DuckLakeTransaction::GetCommitOutcome() const {
	return state->commit_outcome;
}

void DuckLakeTransaction::ReportCommitOutcome(DuckLakeCommitOutcome reported) {
	state->ReportCommitOutcome(reported);
}

void DuckLakeTransaction::ApplyServerSideCommit(idx_t schema_version, optional_idx committed_next_file_id) {
	if (snapshot) {
		// as a local commit does, the stats of the committed snapshot are invalidated, older snapshots keep theirs
		auto next_file_id =
		    committed_next_file_id.IsValid() ? committed_next_file_id.GetIndex() : snapshot->next_file_id;
		for (auto &entry : state->dropped_file_stats) {
			ducklake_catalog.InvalidateTableStatsCache(next_file_id, entry.first);
		}
		for (auto &table_id : state->local_changes.GetCompactedTables()) {
			ducklake_catalog.InvalidateTableStatsCache(next_file_id, table_id);
		}
	}
	catalog_version = schema_version;
	if (connection) {
		connection->Commit();
	}
}

void DuckLakeTransaction::DropEmptySupersededInlinedTablesClientSide() {
	DuckLakeCommitContext context;
	context.catalog_version = ducklake_catalog.GetDuckLakeVersion();
	context.query_metadata = [&](string q) {
		return metadata_manager->Query(q);
	};
	context.execute_in_transaction = [&](string q) {
		return metadata_manager->ExecuteDropInTransaction(q);
	};
	context.invalidate_schema_cache = [&](idx_t schema_version) {
		ducklake_catalog.InvalidateSchemaCache(schema_version);
	};
	try {
		DuckLakeTransactionState::DropEmptySupersededInlinedTables(context);
	} catch (std::exception &ex) {
		ReportPostCommitError(ErrorData(ex).Message());
	}
}

void DuckLakeTransaction::RunPostCommitCleanup(const std::function<void()> &cleanup) {
	try {
		RestartMetadataTransaction();
		// the catalog must still have the attached version
		metadata_manager->GetSnapshot();
		cleanup();
		connection->Commit();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		try {
			if (connection->HasActiveTransaction()) {
				connection->Rollback();
			}
		} catch (std::exception &) { // NOLINT
		}
		ReportPostCommitError(error.Message());
	}
}

void DuckLakeTransaction::DeleteUnreachableInlinedRowsAfterCommit() {
	RunPostCommitCleanup([&]() { metadata_manager->DeleteUnreachableInlinedRows(); });
	if (metadata_manager->HasExpiredFileTables()) {
		// a transaction of its own, so that a failed delete of inlined rows does not keep these rows
		RunPostCommitCleanup([&]() { metadata_manager->DeleteExpiredFileDeletions(); });
	}
}

void DuckLakeTransaction::ReportPostCommitError(const string &message) {
	DUCKDB_LOG_WARNING(db, StringUtil::Format("DuckLake post-commit cleanup failed: %s", message));
}

//! What a commit attempt holds of the commit attempt lock of its catalog
struct CommitAttemptGuard {
	annotated_shared_lock<StorageLock> shared;
	annotated_unique_lock<StorageLock> alone;
};

void DuckLakeTransaction::RunCommitLoop(ClientContext &client_context, DuckLakeSnapshot transaction_snapshot,
                                        const TransactionChangeInformation &transaction_changes,
                                        const DuckLakeRetryConfig &retry_config) {
	vector<unique_ptr<SQLStatement>> inlined_inserts;
	DuckLakeCommitContext context;
	context.conflict_query_executor = [&](string q) -> unique_ptr<QueryResult> {
		auto result = metadata_manager->Query(transaction_snapshot, q);
		result->ThrowIfError("Failed to commit DuckLake transaction - failed to get snapshot and "
		                     "snapshot changes for conflict resolution:");
		return result;
	};
	context.inlined_file_deletion_table_exists = [&](TableIndex table_id) {
		return metadata_manager->CommittedInlinedDeletionTableExists(
		    DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id));
	};
	context.registered_inlined_table_exists = [&](const Identifier &table_name) {
		return metadata_manager->RegisteredInlinedTableExists(table_name);
	};
	context.merged_inlined_target = [&](DuckLakeSnapshot &snapshot, TableIndex table_id, idx_t first_snapshot,
	                                    string &batch_query) {
		return metadata_manager->MergedInlinedTarget(snapshot, table_id, first_snapshot, batch_query);
	};
	context.move_inlined_tables = [&](const DuckLakeBranchMerge &merge) {
		return metadata_manager->MoveInlinedTablesSql(merge, context.bounded_lock_wait_sql);
	};
	context.list_inlined_tables = [&](const vector<idx_t> &branch_ids) {
		return metadata_manager->ListInlinedTables(branch_ids);
	};
	context.list_branch_files = [&](const vector<idx_t> &branch_ids, const map<idx_t, idx_t> &kept) {
		return metadata_manager->ListBranchFiles(branch_ids, kept);
	};
	context.get_snapshot = [&]() {
		return GetSnapshot();
	};
	vector<DuckLakeSnapshotInfo> committed_expiry;
	bool expired_by_statements = false;
	bool snapshot_lock_failed = false;
	bool snapshots_locked = false;
	if (ExpiresSnapshotsOnCommit()) {
		context.get_expired_snapshots = [&](idx_t attempt, idx_t latest_snapshot_id) {
			expired_by_statements = attempt == 0 && !metadata_manager->CommitsEachStatement();
			return ExpiredSnapshotsForCommit(attempt, latest_snapshot_id);
		};
		context.lock_snapshots = [&]() {
			// every other commit waits behind the request, so it is short once this lock was not free in time
			auto result = metadata_manager->LockSnapshots(snapshot_lock_failed);
			if (!result) {
				return false;
			}
			snapshot_lock_failed = snapshot_lock_failed || result->HasError();
			result->ThrowIfError("Failed to lock the snapshots: ");
			snapshots_locked = true;
			return true;
		};
		context.cleanup_expired_snapshots = [&](const vector<DuckLakeSnapshotInfo> &expired) {
			if (expired_by_statements) {
				metadata_manager->DeleteUnreachableInlinedRows();
				metadata_manager->DeleteExpiredFileDeletions();
				return;
			}
			for (auto &snapshot : expired) {
				ducklake_catalog.InvalidateSchemaCache(snapshot.schema_version);
			}
			if (metadata_manager->CommitsEachStatement()) {
				// the batch has committed on the server, a failure must not repeat it
				committed_expiry = expired;
				return;
			}
			metadata_manager->CleanupExpiredSnapshots(expired);
		};
		context.only_expires_snapshots = !ChangesMadeBesidesExpiry();
	}
	// a file a merge or a rebase writes is listed among the written files of the transaction ahead of its creation
	auto add_merged_file = [&](const string &path) {
		state->AddMergedFile(path);
	};
	context.rewrite_merged_delete_file = [&, add_merged_file](const DuckLakeMergedDeleteFile &file, idx_t fork,
	                                                          idx_t offset) {
		// the client context has no active transaction during the commit
		return DuckLakeDeleteFileWriter::MoveSnapshots(*GetConnection().context, *this, file, fork, offset,
		                                               add_merged_file);
	};
	context.rewrite_merged_data_file = [&, add_merged_file](const DuckLakeMergedDataFile &file, idx_t fork,
	                                                        idx_t offset) {
		return DuckLakeInsert::MoveSnapshots(*GetConnection().context, *this, file, fork, offset, add_merged_file);
	};
	context.set_delete_commit_snapshot = [&](idx_t commit_snapshot) {
		// the client context has no active transaction during the commit
		state->local_changes.SetDeleteCommitSnapshot(*GetConnection().context, *this, commit_snapshot);
	};
	bool drops_inlined_tables = false;
	context.bounded_lock_wait_sql = [&](const string &statements) {
		if (snapshots_locked) {
			// the lock already limits every other wait of the attempt, which a timeout starts over without the lock
			return statements;
		}
		drops_inlined_tables = true;
		return metadata_manager->BoundedLockWaitSql(statements);
	};
	auto config_option_lock = ConfigOptionLockSql();
	context.locks_config_options = !config_option_lock.empty();
	bool option_lock_failed = false;
	context.execute_commit_batch = [&](DuckLakeSnapshot snapshot, string &query) {
		option_lock_failed = false;
		unique_ptr<QueryResult> result;
		if (!query.empty()) {
			result = metadata_manager->Execute(snapshot, query);
		}
		for (auto &insert : inlined_inserts) {
			if (result->HasError()) {
				break;
			}
			// Table creation must finish before binding the inlined INSERT.
			result = ExecuteStatement(std::move(insert));
		}
		inlined_inserts.clear();
		if ((!result || !result->HasError()) && !config_option_lock.empty()) {
			// the lock is taken last, so that it is only held until the commit
			auto lock = config_option_lock;
			result = metadata_manager->Execute(snapshot, lock);
			// the update of the version row fails after another commit updated it, or under READ COMMITTED waits
			// for that commit and then sees its options
			option_lock_failed = result->HasError() || ConfigOptionsWrittenByOthers();
			if (option_lock_failed && !result->HasError()) {
				throw TransactionException("Another transaction wrote options that this transaction changed");
			}
		}
		return result;
	};
	// what a check of the attached branch finds is final, no rule for metadata catalog errors applies to its text
	bool branch_check_failed = false;
	context.is_retryable_metadata_error = [&](const string &message) {
		return !branch_check_failed && (option_lock_failed || metadata_manager->IsRetryableCommitError(message));
	};
	context.is_lock_timeout = [&](const ErrorData &error) {
		// a reader holds an inlined table while it stays open, so a commit that drops or renames one is not tried again
		return !branch_check_failed && !drops_inlined_tables && metadata_manager->IsLockTimeout(error);
	};
	context.is_catalog_rejection = [&](const string &message) {
		return metadata_manager->IsCatalogRejection(message);
	};
	// a retry rolls back what the statements wrote to the metadata
	context.skip_retry = [&]() {
		return option_lock_failed && metadata_written;
	};
	context.commit_error_hint = [&](const string &message) {
		if (context.skip_retry()) {
			return string("Another transaction changed options at the same time, and a retry would undo what the "
			              "statements of this transaction wrote to the metadata, such as expired snapshots. Run the "
			              "transaction again.\n");
		}
		return branch_check_failed ? string() : metadata_manager->CommitErrorHint(message);
	};
	context.flush_cache_if_pending = [&]() {
		if (metadata_manager->TakePendingCacheClear()) {
			metadata_manager->ClearCache();
		}
	};
	// an expiry reads more in an attempt than a small commit needs in all, so its retry runs without other attempts
	CommitAttemptGuard attempt_guard;
	auto &commit_attempt_lock = ducklake_catalog.GetCommitAttemptLock();
	context.try_join_attempts = [&](idx_t attempt) {
		if (attempt_guard.shared.owns_lock()) {
			return true;
		}
		if (attempt > 0 && ExpiresSnapshotsOnCommit()) {
			// it runs alone, or it started over and holds nothing, as it can wait without an end
			return true;
		}
		// waiting here could deadlock, the metadata transaction is already open
		attempt_guard.shared = annotated_shared_lock<StorageLock>(commit_attempt_lock, std::try_to_lock);
		return attempt_guard.shared.owns_lock();
	};
	// what a retry writes before its batch can wait for another transaction or for the storage
	bool writes_before_batch = WroteMetadata() || !state->merged_branches.empty() || !state->rebased_branches.empty() ||
	                           state->local_changes.HasDatedNewDeletes();
	context.wait_before_retry = [&]() {
		if (ExpiresSnapshotsOnCommit()) {
			attempt_guard.alone = annotated_unique_lock<StorageLock>(commit_attempt_lock);
			return;
		}
		annotated_shared_lock<StorageLock> no_expiry_retries(commit_attempt_lock);
		if (!writes_before_batch) {
			// the retry of the next expiry waits for this attempt, so it cannot send the commit back again
			attempt_guard.shared = std::move(no_expiry_retries);
		}
	};
	context.commit_connection = [&]() {
		auto ended_attempt = std::move(attempt_guard);
		connection->Commit();
	};
	context.read_commit_outcome = [&](const DuckLakeSnapshot &commit_snapshot) {
		vector<string> created_files;
		state->GetWrittenFiles(created_files, false);
		return metadata_manager->ReadCommitOutcome(commit_snapshot, created_files);
	};
	context.try_rollback = [&]() {
		auto ended_attempt = std::move(attempt_guard);
		ErrorData rollback_error;
		if (connection->context->transaction.HasActiveTransaction()) {
			try {
				connection->Rollback();
			} catch (std::exception &ex) {
				rollback_error = ErrorData(ex);
			}
		}
		// Rollback can remove tables that were cached while binding inlined INSERTs.
		metadata_manager->ClearCache();
		if (rollback_error.HasError()) {
			rollback_error.Throw();
		}
	};
	context.prepare_retry = [&]() {
		option_lock_failed = false;
		drops_inlined_tables = false;
		snapshots_locked = false;
		inlined_inserts.clear();
		metadata_manager->ClearInlinedTableCaches();
		RestartMetadataTransaction();
		snapshot.reset();
	};
	context.verify_retry = [&]() {
		if (ExpiredSnapshotsInMetadataTransaction() && !ExpiresSnapshotsOnCommit()) {
			// the rollback of the failed attempt undid the expiry, which only a catalog with snapshot tags repeats
			throw TransactionException("Transaction conflict - a concurrent commit preceded the commit of a "
			                           "transaction that expires snapshots, run the transaction again");
		}
	};
	context.rewrite_before_retry = [&]() {
		RewriteConfigOptions();
		if (!cleaned_up_files.empty()) {
			metadata_manager->RemoveFilesScheduledForCleanup(cleaned_up_files);
		}
	};
	context.query_metadata = [&](string q) {
		return metadata_manager->Query(q);
	};
	context.execute_in_transaction = [&](string q) {
		return metadata_manager->ExecuteDropInTransaction(q);
	};
	context.query_metadata_with_snapshot = [&](DuckLakeSnapshot s, string q) {
		return metadata_manager->Query(s, q);
	};
	context.try_append_data_files = [&](DuckLakeSnapshot &snapshot, const vector<DuckLakeFileInfo> &files,
	                                    const vector<DuckLakeTableInfo> &new_tables) {
		return metadata_manager->TryAppendDataFiles(snapshot, files, new_tables);
	};
	context.write_inlined_tables = [&](DuckLakeSnapshot snapshot, const vector<DuckLakeTableInfo> &tables,
	                                   const set<TableIndex> &replaced_tables) {
		return metadata_manager->WriteNewInlinedTables(client_context, snapshot, tables, replaced_tables);
	};
	context.write_inlined_file_deletes = [&](const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes) {
		return metadata_manager->WriteNewInlinedFileDeletesSqlBatch(new_deletes);
	};
	context.write_inlined_data = [&](DuckLakeSnapshot &snapshot, const vector<DuckLakeInlinedDataInfo> &new_data,
	                                 const vector<DuckLakeTableInfo> &new_tables,
	                                 const vector<DuckLakeTableInfo> &new_inlined_data_tables_result) {
		return metadata_manager->WriteNewInlinedData(client_context, snapshot, new_data, new_tables,
		                                             new_inlined_data_tables_result, inlined_inserts);
	};
	// a commit reads the stats of the tables it changes in one query, not of the whole lake
	auto commit_tables = transaction_changes.GetChangedTables();
	for (auto &entry : state->local_changes.Changes()) {
		commit_tables.push_back(entry.first);
	}
	context.get_table_stats = [&](TableIndex table_id) {
		return ducklake_catalog.GetTableStats(*this, GetSnapshot(), table_id, &commit_tables);
	};
	context.get_table_path = [&](TableIndex table_id) {
		// a table keeps the path it was created with, the commit does not load the catalog for it
		return ducklake_catalog.GetLoadedTableDataPath(transaction_snapshot, table_id);
	};
	context.column_holds_values = [&](TableIndex table_id, FieldIndex column_id, idx_t snapshot_id) {
		auto cached_snapshot = ducklake_catalog.OlderColumnsWithValuesSnapshot(table_id, column_id, snapshot_id);
		if (cached_snapshot.IsValid()) {
			// the commits of other catalogs keep the columns found with values of the tables they did not change
			set<TableIndex> changed;
			bool known = metadata_manager->GetTablesWithRemovedValues(cached_snapshot.GetIndex(), snapshot_id, changed);
			ducklake_catalog.AdvanceColumnsWithValues(cached_snapshot.GetIndex(), snapshot_id,
			                                          known ? &changed : nullptr);
		}
		return ducklake_catalog.ColumnHoldsValues(table_id, column_id, snapshot_id);
	};
	context.set_column_holds_values = [&](TableIndex table_id, FieldIndex column_id, idx_t snapshot_id) {
		ducklake_catalog.SetColumnHoldsValues(table_id, column_id, snapshot_id);
	};
	auto get_table_entry = [&](TableIndex table_id) -> optional_ptr<DuckLakeTableEntry> {
		auto entry = ducklake_catalog.GetEntryById(*this, transaction_snapshot, table_id);
		if (!entry) {
			// LCOV_EXCL_START
			return nullptr;
			// LCOV_EXCL_STOP
		}
		return entry->Cast<DuckLakeTableEntry>();
	};
	context.get_table_column_schema = [&](TableIndex table_id) {
		// The full flattened schema at the commit snapshot: top-level roots (is_root=true) plus every nested
		// struct/list/map/array leaf (is_root=false). Roots carry the inlined-data merge (TryMergeInlinedStats
		// references columns by name and bails on any non-scalar root); leaves carry their own per-file stats keyed
		// by leaf FieldIndex, which the rewrite recompute must merge. Each node uses its authoritative stored
		// FieldIndex (ALTER ADD FIELD makes nested leaf ids non-contiguous, so they cannot be re-derived).
		vector<DuckLakeColumnSchemaEntry> schema;
		auto table = get_table_entry(table_id);
		if (!table) {
			// LCOV_EXCL_START
			return schema;
			// LCOV_EXCL_STOP
		}
		std::function<void(const DuckLakeFieldId &, bool)> add_field = [&](const DuckLakeFieldId &field, bool is_root) {
			schema.push_back({field.GetFieldIndex(), field.Name(), field.Type(), is_root});
			for (auto &child : field.Children()) {
				add_field(*child, false);
			}
		};
		for (auto &field : table->GetFieldData().GetFieldIds()) {
			add_field(*field, true);
		}
		return schema;
	};
	context.cast_inlined_column = [&](const string &column, const LogicalType &type) {
		return metadata_manager->CastColumnToTarget(column, type);
	};
	context.get_inlined_table_names = [&](TableIndex table_id) {
		vector<Identifier> names;
		auto table = get_table_entry(table_id);
		if (!table) {
			// LCOV_EXCL_START
			return names;
			// LCOV_EXCL_STOP
		}
		for (auto &t : table->GetInlinedDataTables(*this, transaction_snapshot)) {
			names.push_back(t.table_name);
		}
		return names;
	};
	context.get_net_data_file_row_count = [&](TableIndex table_id) -> idx_t {
		auto table = get_table_entry(table_id);
		return table ? table->GetNetDataFileRowCount(*this) : 0;
	};
	context.build_table_stats = [&](const DuckLakeGlobalStatsInfo &stats) {
		// flushed data commits across a concurrent alter, so its stats take the latest schema
		auto stats_snapshot = transaction_changes.tables_flushed_inlined.empty() ? transaction_snapshot : GetSnapshot();
		auto table_entry = ducklake_catalog.GetEntryById(*this, stats_snapshot, stats.table_id);
		return DuckLakeCatalog::ConstructTableStats(table_entry, stats);
	};
	context.invalidate_schema_cache = [&](idx_t schema_version) {
		ducklake_catalog.InvalidateSchemaCache(schema_version);
	};
	context.set_catalog_version = [&](idx_t schema_version) {
		catalog_version = schema_version;
		committed_snapshot.schema_version = schema_version;
	};
	context.set_committed_snapshot_id = [&](idx_t snapshot_id, idx_t next_catalog_id, idx_t next_file_id) {
		ducklake_catalog.SetCommittedSnapshotId(snapshot_id);
		committed_snapshot.snapshot_id = snapshot_id;
		committed_snapshot.next_catalog_id = next_catalog_id;
		committed_snapshot.next_file_id = next_file_id;
		ducklake_catalog.AdvanceColumnsWithValues(snapshot_id);
	};
	context.set_entry_oids = [&](const ducklake_entry_oids_t &oids) {
		ducklake_catalog.SetEntryOids(oids);
	};
	context.set_table_options = [&](const vector<DuckLakeConfigOption> &options) {
		for (auto &option : options) {
			ducklake_catalog.SetConfigOption(option);
		}
	};
	context.invalidate_table_stats_cache = [&](idx_t next_file_id, TableIndex table_id) {
		ducklake_catalog.InvalidateTableStatsCache(next_file_id, table_id);
	};
	context.report_post_commit_error = [&](const string &message) {
		ReportPostCommitError(message);
	};
	context.write_snapshot = ChangesMade();
	// a catalog that commits each statement publishes the changes when it runs the batch
	context.publishes_with_batch = metadata_manager->CommitsEachStatement();
	context.catalog_version = ducklake_catalog.GetDuckLakeVersion();
	context.commit_chain = ducklake_catalog.AttachedChain();
	if (ducklake_catalog.OnBranch()) {
		// the superseded inlined tables are tables of main, which a commit of a branch leaves
		context.skip_drop_empty_inlined = true;
		context.verify_branch_writes = [&]() {
			VerifyBranchWrites(branch_check_failed);
		};
		context.verify_commit_chain = [&]() {
			VerifyAttachedChain(branch_check_failed);
		};
	}
	context.snapshot_and_stats_query =
	    metadata_manager->GetSnapshotAndStatsAndChangesQuery(transaction_snapshot, context.SupportsV1_1Metadata());
	state->Commit(transaction_changes, retry_config, context);
	if (!committed_expiry.empty()) {
		try {
			metadata_manager->CleanupExpiredSnapshots(committed_expiry);
		} catch (std::exception &ex) {
			ReportPostCommitError(ErrorData(ex).Message());
		}
	}
}

//! The rows of an option name no branch
static void VerifyCanChangeOptions(const DuckLakeCatalog &catalog) {
	if (catalog.OnBranch()) {
		catalog.ThrowUnsupportedOnBranch("changing options",
		                                 "options are shared by every branch, change them on an attach of main");
	}
}

void DuckLakeTransaction::SetConfigOption(const DuckLakeConfigOption &option) {
	VerifyCanChangeOptions(ducklake_catalog);
	// write the config option to the metadata
	auto metadata_rows = metadata_manager->SetConfigOption(option);
	// the catalog copy is not transactional - remember the previous value so a rollback can restore it
	config_option_undo.push_back(ducklake_catalog.SetConfigOption(option));
	config_option_undo.back().metadata_rows = ConfigOptionRows(config_option_undo.size() - 1, metadata_rows);
}

void DuckLakeTransaction::ResetConfigOption(const DuckLakeConfigOption &option) {
	VerifyCanChangeOptions(ducklake_catalog);
	if (metadata_manager->ResetConfigOption(option)) {
		config_option_undo.push_back(ducklake_catalog.ResetConfigOption(option));
	}
}

void DuckLakeTransaction::ClearMaintenanceChanges() {
	lock_guard<mutex> guard(maintenance_lock);
	expired_in_metadata_transaction = false;
	cleaned_up_files.clear();
}

string DuckLakeTransaction::ConfigOptionLockSql() const {
	// a commit that failed on the lock would restore expired snapshots whose files are gone, so it takes none
	if (config_option_undo.empty() || removed_files_after_expiry) {
		return string();
	}
	return metadata_manager->ConfigOptionLockSql();
}

static bool IsSameConfigOption(const DuckLakeConfigOption &a, const DuckLakeConfigOption &b) {
	return a.option.key == b.option.key && a.schema_id == b.schema_id && a.table_id == b.table_id;
}

optional_idx DuckLakeTransaction::EarlierConfigOptionChange(const DuckLakeConfigOption &option,
                                                            idx_t change_index) const {
	for (idx_t earlier = change_index; earlier > 0; earlier--) {
		if (IsSameConfigOption(config_option_undo[earlier - 1].option, option)) {
			return earlier - 1;
		}
	}
	return optional_idx();
}

idx_t DuckLakeTransaction::ConfigOptionRows(idx_t change_index, idx_t written_rows) const {
	auto earlier = EarlierConfigOptionChange(config_option_undo[change_index].option, change_index);
	if (!earlier.IsValid()) {
		return written_rows;
	}
	// the rows that other commits added since the earlier change are not the transaction's
	return MaxValue<idx_t>(config_option_undo[earlier.GetIndex()].metadata_rows, 1);
}

bool DuckLakeTransaction::ConfigOptionsWrittenByOthers() {
	for (idx_t i = 0; i < config_option_undo.size(); i++) {
		auto &change = config_option_undo[i];
		// the last change of an option decides the rows it has
		bool changed_again = false;
		for (idx_t later = i + 1; later < config_option_undo.size(); later++) {
			changed_again = changed_again || IsSameConfigOption(config_option_undo[later].option, change.option);
		}
		if (changed_again) {
			continue;
		}
		auto rows = metadata_manager->ConfigOptionRowCount(change.option);
		if (rows != change.metadata_rows) {
			return true;
		}
		// under READ COMMITTED a set matches no row when another commit reset the option and set it again
		if (!change.reset &&
		    metadata_manager->ConfigOptionRowCount(change.option, &change.option.option.value) != rows) {
			return true;
		}
	}
	return false;
}

void DuckLakeTransaction::RewriteConfigOptions() {
	if (metadata_manager->CommitsEachStatement()) {
		// the option writes were committed when they were made, the rollback kept them
		return;
	}
	for (idx_t i = 0; i < config_option_undo.size(); i++) {
		auto &change = config_option_undo[i];
		if (change.reset) {
			metadata_manager->ResetConfigOption(change.option);
		} else {
			change.metadata_rows = ConfigOptionRows(i, metadata_manager->SetConfigOption(change.option));
		}
		rewrote_config_options = true;
	}
}

DuckLakeSnapshotCommit DuckLakeTransaction::GetCommitInfo() {
	lock_guard<mutex> guard(commit_info_lock);
	return state->commit_info;
}

void DuckLakeTransaction::SetCommitMessage(const DuckLakeSnapshotCommit &option) {
	// a cherry pick of the same statement checks and sets the info under this lock
	lock_guard<mutex> guard(commit_info_lock);
	state->commit_info = option;
}

string DuckLakeTransaction::FindSnapshotTag(const string &name) {
	if (state->new_snapshot_tags.find(name) != state->new_snapshot_tags.end()) {
		return name;
	}
	auto tags = GetMetadataManager().GetSnapshotTags();
	VerifyAttachedBranchRow();
	auto committed = FindCommittedSnapshotTag(name, tags);
	return committed ? committed->name : string();
}

optional_ptr<const DuckLakeSnapshotTagInfo>
DuckLakeTransaction::FindCommittedSnapshotTag(const string &name, vector<DuckLakeSnapshotTagInfo> &tags) {
	for (auto &tag : tags) {
		if (StringUtil::CIEquals(tag.name, name) &&
		    state->dropped_snapshot_tags.find(tag.name) == state->dropped_snapshot_tags.end() &&
		    state->expired_snapshot_tags.find(tag.name) == state->expired_snapshot_tags.end()) {
			return tag;
		}
	}
	return nullptr;
}

bool DuckLakeTransaction::SnapshotTagExpired(const DuckLakeSnapshotTagInfo &tag) const {
	return !tag.expires_at.IsNull() && tag.expires_at.GetValue<timestamp_tz_t>() <= start_time;
}

void DuckLakeTransaction::CheckSnapshotTagExpiry(const string &name, const Value &expires_at) const {
	if (!expires_at.IsNull() && expires_at.GetValue<timestamp_tz_t>() <= start_time) {
		throw InvalidInputException("The expiry time of snapshot tag \"%s\" has passed", name);
	}
}

void DuckLakeTransaction::CheckSnapshotTagBranch(const DuckLakeSnapshotTagInfo &tag) {
	if (!ducklake_catalog.OnBranch() || tag.snapshot_branch_id == ducklake_catalog.AttachedBranchId()) {
		return;
	}
	auto branches = GetMetadataManager().LoadBranches();
	VerifyAttachedBranchRowIn(branches);
	// a branch without a name holds the commits a reset kept, no expiry can commit on it
	auto owner = DuckLakeBranchChain::FindBranch(branches, tag.snapshot_branch_id);
	if (owner && owner->name.empty()) {
		return;
	}
	// every expiry keeps the snapshots a branch of the chain continues from
	DuckLakeBranchSegment tagged {tag.snapshot_branch_id, tag.snapshot_id};
	auto &segments = ducklake_catalog.AttachedChain().Segments();
	if (std::find(segments.begin(), segments.end(), tagged) == segments.end()) {
		throw InvalidInputException("A snapshot tag written on a branch can only name a snapshot of that branch or "
		                            "one it continues from");
	}
}

void DuckLakeTransaction::CreateSnapshotTag(const string &name, idx_t snapshot_id, const Value &expires_at) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	// the name of a tag that an expiry of this transaction drops stays taken until the commit, as on Quack
	if (!FindSnapshotTag(name).empty() || state->expired_snapshot_tags.count(name)) {
		throw InvalidInputException("A snapshot tag with the name \"%s\" already exists", name);
	}
	CheckSnapshotTagExpiry(name, expires_at);
	CheckNotExpiredInTransaction(snapshot_id, "tag");
	DuckLakeSnapshotTagInfo tag;
	tag.name = name;
	tag.snapshot_id = snapshot_id;
	tag.snapshot_branch_id = ducklake_catalog.AttachedChain().OwnerOf(snapshot_id);
	tag.expires_at = expires_at;
	CheckSnapshotTagBranch(tag);
	state->new_snapshot_tags[name] = std::move(tag);
}

bool DuckLakeTransaction::ExpiredInTransaction(idx_t snapshot_id) {
	auto expired = expired_in_transaction;
	for (auto &filter : expiry_filters) {
		auto selected = ExpirableSnapshotsInternal(filter);
		expired.insert(expired.end(), selected.begin(), selected.end());
	}
	if (!expiry_filters.empty()) {
		// the selections followed the chain of the attached branch
		VerifyAttachedBranchRow();
	}
	for (auto &snapshot : expired) {
		if (snapshot.id == snapshot_id) {
			return true;
		}
	}
	return false;
}

void DuckLakeTransaction::CheckNotExpiredInTransaction(idx_t snapshot_id, const char *action) {
	if (ExpiredInTransaction(snapshot_id)) {
		throw InvalidInputException("Cannot %s snapshot %d, it is expired by this transaction", action, snapshot_id);
	}
}

void DuckLakeTransaction::ExpireReleasedSnapshots() {
	// a deferred expiry selects its snapshots when the transaction commits
	if (GetMetadataManager().CommitsEachStatement()) {
		return;
	}
	for (auto &filter : expiry_filters) {
		ExpireSnapshotsNow(filter);
	}
}

DuckLakeSnapshotTagInfo DuckLakeTransaction::LiveSnapshotTag(const string &name) {
	auto local_tag = state->new_snapshot_tags.find(name);
	if (local_tag != state->new_snapshot_tags.end()) {
		return local_tag->second;
	}
	auto tags = GetMetadataManager().GetSnapshotTags();
	VerifyAttachedBranchRow();
	auto committed = FindCommittedSnapshotTag(name, tags);
	if (!committed) {
		throw InvalidInputException("A snapshot tag with the name \"%s\" does not exist", name);
	}
	return *committed;
}

void DuckLakeTransaction::ChangeSnapshotTag(const DuckLakeSnapshotTagInfo &tag, DuckLakeSnapshotTagInfo changed) {
	CheckSnapshotTagBranch(changed);
	if (tag.created_snapshot_id.IsValid()) {
		// a new row also when nothing changes, so that the commit conflicts with every concurrent change of the tag
		state->dropped_snapshot_tags[tag.name] = tag;
		changed.created_snapshot_id = optional_idx();
	}
	state->new_snapshot_tags[tag.name] = std::move(changed);
}

void DuckLakeTransaction::ReplaceSnapshotTag(const string &name, idx_t snapshot_id, optional_idx expected_snapshot_id) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto tag = LiveSnapshotTag(name);
	// the moved tag keeps its expiry time
	CheckSnapshotTagExpiry(tag.name, tag.expires_at);
	if (expected_snapshot_id.IsValid() && expected_snapshot_id.GetIndex() != tag.snapshot_id) {
		throw InvalidInputException("The snapshot tag \"%s\" names snapshot %d, not the expected snapshot %d", name,
		                            tag.snapshot_id, expected_snapshot_id.GetIndex());
	}
	CheckNotExpiredInTransaction(snapshot_id, "tag");
	auto changed = tag;
	changed.snapshot_id = snapshot_id;
	changed.snapshot_branch_id = ducklake_catalog.AttachedChain().OwnerOf(snapshot_id);
	ChangeSnapshotTag(tag, std::move(changed));
	ExpireReleasedSnapshots();
}

void DuckLakeTransaction::SetSnapshotTagExpiry(const string &name, const Value &expires_at) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto tag = LiveSnapshotTag(name);
	CheckSnapshotTagExpiry(tag.name, expires_at);
	auto changed = tag;
	changed.expires_at = expires_at;
	ChangeSnapshotTag(tag, std::move(changed));
}

void DuckLakeTransaction::DropSnapshotTag(const string &name) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	if (state->new_snapshot_tags.erase(name)) {
		ExpireReleasedSnapshots();
		return;
	}
	auto tags = GetMetadataManager().GetSnapshotTags();
	VerifyAttachedBranchRow();
	auto committed = FindCommittedSnapshotTag(name, tags);
	if (!committed) {
		throw InvalidInputException("A snapshot tag with the name \"%s\" does not exist", name);
	}
	state->dropped_snapshot_tags[committed->name] = *committed;
	ExpireReleasedSnapshots();
}

vector<DuckLakeBranchInfo> DuckLakeTransaction::LoadBranchesForNewBranch(const string &name) {
	if (StringUtil::CIEquals(name, "main")) {
		throw InvalidInputException("A branch cannot be named \"main\"");
	}
	auto branches = GetMetadataManager().LoadBranches();
	if (DuckLakeBranchChain::FindBranch(state->new_branches, name) ||
	    DuckLakeBranchChain::FindBranch(branches, name, state->dropped_branches)) {
		throw InvalidInputException("A branch with the name \"%s\" already exists", name);
	}
	return branches;
}

void DuckLakeTransaction::CreateBranch(const string &name, idx_t parent_branch_snapshot) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto branches = LoadBranchesForNewBranch(name);
	CheckNotExpiredInTransaction(parent_branch_snapshot, "branch from");
	QueueNewBranch(name, ducklake_catalog.AttachedChain().OwnerOf(parent_branch_snapshot), parent_branch_snapshot,
	               branches);
	if (GetMetadataManager().IsRemote()) {
		// the name can have read a branch that another commit dropped since
		ForgetSnapshotName(name);
	}
}

void DuckLakeTransaction::QueueNewBranch(const string &name, idx_t parent_id, idx_t parent_branch_snapshot,
                                         const vector<DuckLakeBranchInfo> &branches) {
	// the commit gives the branch its id
	DuckLakeBranchInfo branch;
	branch.branch_id = DConstants::INVALID_INDEX;
	branch.name = name;
	branch.parent_id = parent_id;
	branch.parent_branch_snapshot = parent_branch_snapshot;
	auto parent = DuckLakeBranchChain::FindBranch(branches, parent_id);
	branch.parent_named = parent && !parent->name.empty();
	state->new_branches.push_back(std::move(branch));
}

void DuckLakeTransaction::CreateBranch(const string &name, const string &from_branch,
                                       optional_ptr<const BoundAtClause> at_clause) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto branches = LoadBranchesForNewBranch(name);
	auto pending = DuckLakeBranchChain::FindBranch(state->new_branches, from_branch);
	if (pending) {
		if (state->ResetsBranch(from_branch)) {
			throw InvalidInputException(
			    "Branch \"%s\" is reset by this transaction and can be branched from after its commit", pending->name);
		}
		throw InvalidInputException(
		    "Branch \"%s\" is created by this transaction and can be branched from after its commit", pending->name);
	}
	auto named = DuckLakeBranchChain::FindBranch(branches, from_branch, state->dropped_branches);
	if (!named) {
		throw InvalidInputException("A branch with the name \"%s\" does not exist", from_branch);
	}
	auto chain = DuckLakeBranchChain::Resolve(branches, named->branch_id);
	// refuses a source whose row is gone or holds another name
	auto check_source_row = [&](const vector<DuckLakeBranchInfo> &rows) {
		auto row = DuckLakeBranchChain::FindBranch(rows, named->branch_id);
		if (!row || !StringUtil::CIEquals(row->name, named->name)) {
			throw InvalidInputException("A branch with the name \"%s\" does not exist", from_branch);
		}
	};
	unique_ptr<DuckLakeSnapshot> head;
	unique_ptr<DuckLakeSnapshot> fork;
	try {
		fork = FindBranchSnapshot(chain, named->name, at_clause, "branch from", head);
	} catch (InvalidInputException &) {
		// a refusal rests on rows read behind the listing, a source that is gone or lost its name is told first
		check_source_row(GetMetadataManager().LoadBranches());
		throw;
	}
	// the branches are listed again behind the lookups, a row found now was there when they ran
	auto rows_now = GetMetadataManager().LoadBranches();
	check_source_row(rows_now);
	// the commit ends the creation once its parent lost the name it holds now
	QueueNewBranch(name, fork->branch_id, fork->snapshot_id, rows_now);
}

const DuckLakeBranchInfo &DuckLakeTransaction::LoadNamedBranch(const string &name,
                                                               vector<DuckLakeBranchInfo> &branches) {
	branches = GetMetadataManager().LoadBranches();
	auto committed = DuckLakeBranchChain::FindBranch(branches, name, state->dropped_branches);
	if (!committed) {
		throw InvalidInputException("A branch with the name \"%s\" does not exist", name);
	}
	return *committed;
}

const DuckLakeBranchInfo &DuckLakeTransaction::LoadCommittedBranch(const string &name, const char *change,
                                                                   vector<DuckLakeBranchInfo> &branches,
                                                                   optional_idx expected_branch_id) {
	if (StringUtil::CIEquals(name, "main")) {
		throw InvalidInputException("The main branch cannot be %s", change);
	}
	branches = GetMetadataManager().LoadBranches();
	auto committed = DuckLakeBranchChain::FindBranch(branches, name, state->dropped_branches);
	if (expected_branch_id.IsValid() && (!committed || committed->branch_id != expected_branch_id.GetIndex())) {
		DuckLakeTransactionState::ThrowNameConflict(name, "drop branch", "dropped it already");
	}
	if (!committed) {
		throw InvalidInputException("A branch with the name \"%s\" does not exist", name);
	}
	if (committed->branch_id == 0) {
		// the row of main under another name
		throw InvalidInputException("The main branch cannot be %s", change);
	}
	return *committed;
}

void DuckLakeTransaction::DropBranch(const string &name, optional_idx expected_branch_id) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto &new_branches = state->new_branches;
	auto pending = DuckLakeBranchChain::FindBranch(new_branches, name);
	if (pending) {
		if (state->ResetsBranch(name)) {
			throw InvalidInputException(
			    "Branch \"%s\" is reset by this transaction and can be dropped after its commit", pending->name);
		}
		// a branch this transaction created leaves no trace, its expiries no longer keep what the branch read
		new_branches.erase_at(NumericCast<idx_t>(pending.get() - new_branches.data()));
		committed_tag_names.erase(name);
		committed_branch_names.erase(name);
		// the name asks the committed rows again in every spelling
		ForgetSnapshotName(name);
		ExpireReleasedSnapshots();
		return;
	}
	vector<DuckLakeBranchInfo> branches;
	auto &committed = LoadCommittedBranch(name, "dropped", branches, expected_branch_id);
	auto child = state->FindContinuingBranch(branches, committed.branch_id);
	if (child) {
		throw InvalidInputException("Cannot drop branch \"%s\", branch \"%s\" continues from it", committed.name,
		                            child->name);
	}
	// what the branch kept from an expiry is released by the commit of the drop, not inside this transaction
	state->dropped_branches.push_back(committed);
	if (GetMetadataManager().IsRemote()) {
		// a cached read by the name would answer a version of another type that compares equal
		ForgetSnapshotName(name);
	}
}

void DuckLakeTransaction::ForgetSnapshotName(const string &name) {
	lock_guard<mutex> guard(snapshot_lock);
	for (auto entry = snapshot_cache.begin(); entry != snapshot_cache.end();) {
		auto &unit = StructType::GetChildName(entry->first.type(), 0);
		auto version = GetLookupVersion(StructValue::GetChildren(entry->first)[0]);
		if (unit == "version" && version.type().id() == LogicalTypeId::VARCHAR &&
		    StringUtil::CIEquals(StringValue::Get(version), name)) {
			entry = snapshot_cache.erase(entry);
		} else {
			entry++;
		}
	}
}

void DuckLakeTransaction::ResetBranch(const string &name, const BoundAtClause &at_clause,
                                      optional_idx expected_snapshot_id) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto pending = DuckLakeBranchChain::FindBranch(state->new_branches, name);
	if (pending) {
		if (state->ResetsBranch(name)) {
			throw InvalidInputException(
			    "Branch \"%s\" is reset by this transaction and can be reset again after its commit", pending->name);
		}
		throw InvalidInputException("Branch \"%s\" is created by this transaction and can be reset after its commit",
		                            pending->name);
	}
	vector<DuckLakeBranchInfo> branches;
	auto &committed = LoadCommittedBranch(name, "reset", branches);
	try {
		ResetCommittedBranch(branches, committed, at_clause, expected_snapshot_id);
	} catch (InvalidInputException &) {
		// a refusal rests on rows read behind the listing, a drop or a reset of the branch since then is told first
		DuckLakeTransactionState::CheckResetBranchRow(GetMetadataManager().LoadBranches(), committed);
		throw;
	}
}

//! Fails for a version that names no snapshot in the lineage of a branch
[[noreturn]] static void ThrowNoSnapshotOfBranch(idx_t snapshot_id, const string &branch_name) {
	throw InvalidInputException("No snapshot found at version %d of branch \"%s\"", snapshot_id, branch_name);
}

unique_ptr<DuckLakeSnapshot> DuckLakeTransaction::FindBranchSnapshot(const DuckLakeBranchChain &chain,
                                                                     const string &branch_name,
                                                                     optional_ptr<const BoundAtClause> at_clause,
                                                                     const char *action,
                                                                     unique_ptr<DuckLakeSnapshot> &head) {
	auto &metadata_manager = GetMetadataManager();
	// the snapshot cache answers for the attached chain, so the chain of the branch is read past it
	head = metadata_manager.GetHeadSnapshot(chain);
	unique_ptr<DuckLakeSnapshot> target;
	if (!at_clause) {
		if (!head) {
			throw InvalidInputException("Branch \"%s\" holds no snapshot", branch_name);
		}
		target = make_uniq<DuckLakeSnapshot>(*head);
	} else if (head) {
		target = metadata_manager.FindSnapshot(*at_clause, SnapshotBound::TIME_TRAVEL, head->snapshot_id, chain);
	}
	if (at_clause && at_clause->Unit() == "timestamp") {
		if (!target) {
			DuckLakeMetadataManager::ThrowSnapshotNotFound(*at_clause);
		}
		// a time before a snapshot the lineage lost to an expiry is refused, as on an attach of the branch
		lock_guard<mutex> snapshot_guard(snapshot_lock);
		metadata_manager.CheckSnapshotAfterExpiredGap(*target, at_clause->GetValue(), head->snapshot_id,
		                                              expired_snapshot_ids, chain);
	}
	// a version that names no snapshot is still checked against the expiry of this transaction
	auto snapshot_id = target ? target->snapshot_id : at_clause->GetValue().GetValue<idx_t>();
	if (chain.OwnerOf(snapshot_id) == ducklake_catalog.AttachedBranchId()) {
		// an expiry of this transaction removes snapshots of the attached branch alone, at once unless deferred
		CheckNotExpiredInTransaction(snapshot_id, action);
	}
	if (!target) {
		ThrowNoSnapshotOfBranch(snapshot_id, branch_name);
	}
	return target;
}

void DuckLakeTransaction::ResetCommittedBranch(const vector<DuckLakeBranchInfo> &branches,
                                               const DuckLakeBranchInfo &committed, const BoundAtClause &at_clause,
                                               optional_idx expected_snapshot_id) {
	auto chain = DuckLakeBranchChain::Resolve(branches, committed.branch_id);
	unique_ptr<DuckLakeSnapshot> head;
	auto target = FindBranchSnapshot(chain, committed.name, &at_clause, "reset to", head);
	if (target->snapshot_id == head->snapshot_id) {
		throw InvalidInputException("Branch \"%s\" is at snapshot %d already", committed.name, target->snapshot_id);
	}
	if (expected_snapshot_id.IsValid() && expected_snapshot_id.GetIndex() != head->snapshot_id) {
		throw InvalidInputException("Branch \"%s\" is at snapshot %d, not the expected snapshot %d", committed.name,
		                            head->snapshot_id, expected_snapshot_id.GetIndex());
	}
	// the new row continues from the branch that owns the snapshot, the commit retires or drops the row of the name
	QueueNewBranch(committed.name, target->branch_id, target->snapshot_id, branches);
	state->reset_branch_heads[committed.branch_id] = head->snapshot_id;
	state->dropped_branches.push_back(committed);
}

//! Fails for a merge that lands on another branch than its call names, an empty name stands for main
static void CheckIntoBranch(const DuckLakeBranchInfo &branch, const DuckLakeBranchInfo &target,
                            const string &into_branch) {
	bool into_main = target.branch_id == 0;
	if (into_main ? into_branch.empty() : StringUtil::CIEquals(into_branch, target.name)) {
		return;
	}
	auto target_name = into_main ? "main" : target.name;
	auto kept = target.branch_id == branch.parent_id.GetIndex() ? "" : " through the commits a reset kept";
	throw InvalidInputException("Cannot merge branch \"%s\" into \"%s\", it continues from \"%s\"%s and is merged "
	                            "there with into_branch => %s",
	                            branch.name, into_branch.empty() ? "main" : into_branch, target_name, kept,
	                            SQLString::ToString(target_name));
}

DuckLakeBranchMerge DuckLakeTransaction::ReplayBranch(const string &name, bool collect_conflicts, bool queue,
                                                      bool changes_made, const DuckLakeSnapshot &target_head,
                                                      const map<TableIndex, DuckLakeMergeAnswer> &answers, bool rebase,
                                                      const string &into_branch) {
	auto verb = DuckLakeBranchMerge::Verb(rebase);
	if (DuckLakeBranchChain::FindBranch(state->new_branches, name)) {
		if (state->ResetsBranch(name)) {
			throw InvalidInputException("Cannot %s branch \"%s\", this transaction reset it", verb, name);
		}
		throw InvalidInputException("Cannot %s branch \"%s\", this transaction created it", verb, name);
	}
	vector<DuckLakeBranchInfo> branches;
	auto &committed = LoadCommittedBranch(name, rebase ? "rebased" : "merged", branches);
	DuckLakeBranchMerge merge;
	try {
		merge = ReplayCommittedBranch(branches, committed, collect_conflicts, queue, changes_made, target_head, answers,
		                              rebase, into_branch);
	} catch (const std::exception &ex) {
		ErrorData error(ex);
		if (!DuckLakeTransactionState::IsSevereError(error)) {
			// a drop, merge, rebase or reset since the listing is told first, it can drop a table the call reads
			vector<DuckLakeBranchInfo> rows;
			auto refused = DuckLakeTransactionState::IsMergeRefusal(error);
			auto executor = [&](string query) {
				auto &manager = GetMetadataManager();
				// a failed read ends the transaction on Postgres, which can also still list a branch that is gone
				return refused ? manager.Query(std::move(query)) : manager.TryQueryAtHead(std::move(query));
			};
			if (DuckLakeTransactionState::TryListBranches(executor, rows)) {
				// the branch a merge lands on is checked where the first listing held it with a name
				auto listed = committed;
				auto target = DuckLakeBranchChain::FindNamedParent(branches, committed);
				bool parent_named = !rebase && target;
				if (parent_named) {
					listed.parent_id = target->branch_id;
				}
				DuckLakeTransactionState::CheckMergedBranchRow(rows, listed, rebase, parent_named);
			}
		}
		throw;
	}
	if (collect_conflicts && merge.conflicts.empty()) {
		// a list without a conflict needs the branch rows of the moment, a failed listing of them fails it
		DuckLakeTransactionState::CheckMergedBranchRow(GetMetadataManager().LoadBranches(), committed, rebase, false);
	}
	return merge;
}

DuckLakeBranchMerge DuckLakeTransaction::ReplayCommittedBranch(const vector<DuckLakeBranchInfo> &branches,
                                                               const DuckLakeBranchInfo &committed,
                                                               bool collect_conflicts, bool queue, bool changes_made,
                                                               const DuckLakeSnapshot &target_head,
                                                               const map<TableIndex, DuckLakeMergeAnswer> &answers,
                                                               bool rebase, const string &into_branch) {
	auto verb = DuckLakeBranchMerge::Verb(rebase);
	auto &replayed_branches = rebase ? state->rebased_branches : state->merged_branches;
	if (DuckLakeBranchChain::FindBranch(replayed_branches, committed.branch_id)) {
		throw InvalidInputException("Cannot %s branch \"%s\", this transaction %ss it already", verb, committed.name,
		                            verb);
	}
	// a branch this transaction holds through the other function is refused with the verb of that function
	auto &other_branches = rebase ? state->merged_branches : state->rebased_branches;
	if (DuckLakeBranchChain::FindBranch(other_branches, committed.branch_id)) {
		throw InvalidInputException("Cannot %s branch \"%s\", this transaction %ss it already", verb, committed.name,
		                            DuckLakeBranchMerge::Verb(!rebase));
	}
	auto child = state->FindContinuingBranch(branches, committed.branch_id);
	if (child) {
		if (rebase) {
			throw NotImplementedException("Cannot rebase branch \"%s\" yet, branch \"%s\" continues from it",
			                              committed.name, child->name);
		}
		throw InvalidInputException("Cannot merge branch \"%s\", branch \"%s\" continues from it", committed.name,
		                            child->name);
	}
	auto parent = DuckLakeBranchChain::FindBranch(branches, committed.parent_id.GetIndex());
	// a row this transaction resets or drops holds no name behind its commit
	bool nameless =
	    parent && (parent->name.empty() || DuckLakeBranchChain::FindBranch(state->dropped_branches, parent->branch_id));
	if (nameless && parent->branch_id != 0 && (rebase || !state->MergesKeptCommits(branches, committed))) {
		// a rebase takes no row without a name, a merge one that nothing else reads
		throw NotImplementedException("Cannot %s branch \"%s\" yet, it continues from the commits a reset kept "
		                              "and not from main",
		                              verb, committed.name);
	}
	if (rebase && committed.parent_id.GetIndex() != 0) {
		throw NotImplementedException("Cannot rebase branch \"%s\" yet, a branch is rebased onto the head of main, on "
		                              "a DuckLake attached at main, and it has to continue from main",
		                              committed.name);
	}
	auto target = DuckLakeBranchChain::FindNamedParent(branches, committed);
	if (!rebase && target) {
		CheckIntoBranch(committed, *target, into_branch);
		if (target->branch_id != 0 && (collect_conflicts || !answers.empty())) {
			throw NotImplementedException("Cannot merge branch \"%s\" yet, its conflicts are listed and resolved only "
			                              "for a branch that continues from main",
			                              committed.name);
		}
	}
	auto merge = GetMetadataManager().LoadBranchMerge(branches, committed);
	merge.rebase = rebase;
	// the rows of the kept commits are listed with the branch
	vector<idx_t> branch_rows;
	for (auto &rows : merge.source.Segments()) {
		branch_rows.push_back(rows.branch_id);
	}
	DuckLakeTransactionState::ReadMergedInlinedTables(
	    merge, GetMetadataManager().ListInlinedTables(branch_rows),
	    [&](const Identifier &table_name) { return GetMetadataManager().RegisteredInlinedTableExists(table_name); },
	    [&](string query) { return GetMetadataManager().Query(std::move(query)); });
	auto newest_snapshot_id = GetNewestVisibleSnapshotId();
	if (target_head.snapshot_id != newest_snapshot_id) {
		// the file reads of the plan have no bound at an older snapshot
		throw InvalidInputException("Cannot %s branch \"%s\" on a DuckLake attached at snapshot %d, a %s is "
		                            "planned at the head of main, snapshot %d",
		                            verb, committed.name, target_head.snapshot_id, verb, newest_snapshot_id);
	}
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	auto target_id = merge.branch.parent_id.GetIndex();
	auto plan_head = target_head;
	if (target_id == 0) {
		if (target_head.snapshot_id < fork) {
			// a catalog that shows later commits can show a branch newer than what the transaction read of main
			throw TransactionException("Transaction conflict - attempting to %s branch \"%s\" - but it continues "
			                           "from snapshot %d of main and this transaction reads main at snapshot %d",
			                           verb, committed.name, fork, target_head.snapshot_id);
		}
	} else {
		// the snapshot of the transaction is one of main, the head of the target is read past it
		auto result = GetMetadataManager().Query(DuckLakeMetadataManager::NewestOwnSnapshotRowQuery(target_id));
		result->ThrowIfError("Failed to get the newest snapshot of a branch from DuckLake: ");
		auto parent_head = DuckLakeMetadataManager::ParseSnapshot(*result);
		if (!parent_head) {
			DuckLakeTransactionState::ThrowMergeForkMissing(merge);
		}
		plan_head = *parent_head;
	}
	merge.collect_conflicts = collect_conflicts;
	merge.answers = answers;
	DuckLakeTransactionState::PlanBranchMerge(
	    merge, plan_head, [&]() { return GetMetadataManager().ListInlinedTables({}); },
	    [&](string query) { return GetMetadataManager().Query(std::move(query)); });
	bool conflicts = false;
	for (const auto &snapshot : merge.snapshots) {
		conflicts = conflicts || !snapshot.conflict.empty();
	}
	if (!conflicts && !rebase) {
		// behind the conflicts of the plan, which show a change of the columns by main as a conflict
		DuckLakeTransactionState::CheckMergedInlinedColumns(
		    merge, DuckLakeBranchChain::Resolve(branches, committed.branch_id), target_head,
		    ducklake_catalog.SupportsRowVisibility(),
		    [&](DuckLakeSnapshot snapshot, string query) { return GetMetadataManager().Query(snapshot, query); });
	}
	if (!queue) {
		return merge;
	}
	DuckLakeTransactionState::ThrowMergeConflict(merge);
	// what the functions beside the call in its statement change is left to the commit
	if (!state->merged_branches.empty() || !state->rebased_branches.empty() || changes_made) {
		throw InvalidInputException("Cannot %s branch \"%s\", a branch is %sd in a transaction of its own", verb,
		                            committed.name, verb);
	}
	if (!answers.empty()) {
		// every commit attempt plans the merge again with the answers that passed the checks of the call
		auto &call = state->merge_calls[committed.branch_id];
		call.answers = answers;
		// a commit of the branch behind the call holds changes that no answer of the call saw
		call.head = merge.head;
	}
	replayed_branches.push_back(merge.branch);
	return merge;
}

vector<DuckLakeMergedSnapshot> DuckLakeTransaction::MergeBranch(const string &name, const string &into_branch,
                                                                bool dry_run, bool changes_made,
                                                                const map<TableIndex, DuckLakeMergeAnswer> &answers) {
	// an attach at a snapshot name takes the tag lock to resolve the name
	auto target_head = GetSnapshot();
	lock_guard<mutex> guard(snapshot_tag_lock);
	return ReplayBranch(name, false, !dry_run, changes_made, target_head, answers, false, into_branch).snapshots;
}

vector<DuckLakeMergedSnapshot> DuckLakeTransaction::RebaseBranch(const string &name, bool dry_run, bool changes_made) {
	// an attach at a snapshot name takes the tag lock to resolve the name
	auto target_head = GetSnapshot();
	lock_guard<mutex> guard(snapshot_tag_lock);
	return ReplayBranch(name, false, !dry_run, changes_made, target_head, {}, true, string()).snapshots;
}

DuckLakeBranchMerge DuckLakeTransaction::MergeConflicts(const string &name, const string &into_branch) {
	// an attach at a snapshot name takes the tag lock to resolve the name
	auto target_head = GetSnapshot();
	lock_guard<mutex> guard(snapshot_tag_lock);
	return ReplayBranch(name, true, false, false, target_head, {}, false, into_branch);
}

void DuckLakeTransaction::ThrowCannotCherryPick(const DuckLakePickedCommit &commit, const string &reason) {
	throw InvalidInputException("Cannot %s snapshot %d of branch \"%s\": %s", commit.Operation(),
	                            commit.snapshot.snapshot_id, commit.branch_name, reason);
}

//! Whether its client still runs the query, MAXIMUM_QUERY_ID stands for none, as a client that describes runs none
static bool IsRunningQuery(const DuckLakeClientQuery &noted) {
	return noted.query != MAXIMUM_QUERY_ID && noted.query == RunningQuery(noted.client);
}

//! The entry of the extra info that marks the error of a call or a scan beside a cherry pick or a revert
static constexpr const char *BESIDE_PICK = "beside_cherry_pick";

//! Fails for a call of the function or a scan beside a cherry pick or a revert
template <class EXCEPTION>
[[noreturn]] static void ThrowPickBeside(const string &pick_function, const string &function_name) {
	// either reads or moves rows or files of a table while the call checks, removes and writes its rows, in no order
	const unordered_map<string, string> extra_info {{BESIDE_PICK, function_name}};
	throw EXCEPTION(extra_info, StringUtil::Format("%s: not beside %s, call it in a statement of its own",
	                                               pick_function, function_name));
}

bool DuckLakeTransaction::IsRefusedBesidePick(const std::exception &ex) {
	return ErrorData(ex).ExtraInfo().count(BESIDE_PICK) > 0;
}

shared_ptr<DuckLakePickedCommit> DuckLakeTransaction::BindPickedCommit(const string &branch_name, idx_t snapshot_id,
                                                                       bool revert) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto result = make_shared_ptr<DuckLakePickedCommit>();
	auto &commit = *result;
	commit.revert = revert;
	if (revert) {
		// a revert names no branch, its commit stands in the lineage of the attach
		commit.branch_name = "main";
		commit.chain = ducklake_catalog.AttachedChain();
	} else {
		auto pending = DuckLakeBranchChain::FindBranch(state->new_branches, branch_name);
		if (pending) {
			throw InvalidInputException(
			    "Branch \"%s\" is %s by this transaction and can be picked from after its commit", pending->name,
			    state->ResetsBranch(branch_name) ? "reset" : "created");
		}
		vector<DuckLakeBranchInfo> branches;
		auto &branch = LoadNamedBranch(branch_name, branches);
		commit.branch_name = branch.name;
		// the snapshot cache answers for the attached chain, so the chain of the branch is read past it
		commit.chain = DuckLakeBranchChain::Resolve(branches, branch.branch_id);
	}
	commit.snapshot.snapshot_id = snapshot_id;
	commit.snapshot.branch_id = commit.chain.OwnerOf(snapshot_id);
	return result;
}

//! The snapshot rows of a cherry pick or a revert that exist among the given ones and inside the given stretches
static set<pair<idx_t, idx_t>> ReadPickedSnapshots(DuckLakeMetadataManager &metadata_manager,
                                                   const DuckLakePickedCommit &commit,
                                                   const vector<pair<idx_t, idx_t>> &snapshots,
                                                   const vector<string> &stretches = {}) {
	return DuckLakeTransactionState::ExistingSnapshots(
	    [&](string query) {
		    auto result = metadata_manager.Query(query);
		    result->ThrowIfError(
		        StringUtil::Format("Failed to read the snapshots of a %s from DuckLake: ", commit.Operation()));
		    return result;
	    },
	    snapshots, stretches);
}

//! Fails for a picked commit whose snapshot row is gone
static void VerifyNotExpired(const DuckLakePickedCommit &commit) {
	if (commit.snapshot_expired) {
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "the snapshot was expired");
	}
}

//! Fails for a picked commit whose snapshot the attached chain holds
static void VerifyNotHeld(const DuckLakePickedCommit &commit, const DuckLakeBranchChain &attached_chain) {
	if (attached_chain.Contains(commit.snapshot.branch_id, commit.snapshot.snapshot_id)) {
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "the attached branch holds it already");
	}
}

//! Fails for a picked commit behind a snapshot whose row is gone
[[noreturn]] static void ThrowPreviousExpired(const DuckLakePickedCommit &commit) {
	DuckLakeTransaction::ThrowCannotCherryPick(
	    commit,
	    StringUtil::Format("snapshot %d, the snapshot before it, was expired", commit.snapshot.snapshot_id - 1));
}

void DuckLakeTransaction::CheckRevertedSnapshotNotExpired(const DuckLakePickedCommit &commit,
                                                          const pair<idx_t, idx_t> &snapshot) {
	// an expiry of this transaction removes snapshots of the attached branch alone
	if (snapshot.first != ducklake_catalog.AttachedBranchId() || !ExpiredInTransaction(snapshot.second)) {
		return;
	}
	if (snapshot.second >= commit.snapshot.snapshot_id) {
		ThrowCannotCherryPick(commit.At(snapshot.second), "the snapshot is expired by this transaction");
	}
	ThrowCannotCherryPick(
	    commit,
	    StringUtil::Format("snapshot %d, the snapshot before it, is expired by this transaction", snapshot.second));
}

void DuckLakeTransaction::ReadPickedCommit(DuckLakePickedCommit &commit, optional_idx end_snapshot_id) {
	auto &metadata_manager = GetMetadataManager();
	auto snapshot_id = commit.snapshot.snapshot_id;
	if (end_snapshot_id.IsValid() && end_snapshot_id.GetIndex() != snapshot_id) {
		// an end at the commit itself is the call of that commit
		ReadPickedRange(commit, end_snapshot_id.GetIndex());
		return;
	}
	if (commit.revert && snapshot_id > GetSnapshot().snapshot_id) {
		// the attach reads no commit above the snapshot of its transaction
		ThrowNoSnapshotOfBranch(snapshot_id, commit.branch_name);
	}
	if (commit.revert) {
		// an expiry of this transaction is told ahead of the read that misses the row it removed
		lock_guard<mutex> guard(snapshot_tag_lock);
		CheckRevertedSnapshotNotExpired(commit, DuckLakeTransactionState::PickedSnapshots(commit).front());
	}
	if (!metadata_manager.ReadPickedCommit(commit)) {
		ThrowNoSnapshotOfBranch(snapshot_id, commit.branch_name);
	}
	VerifyNotExpired(commit);
	if (!commit.revert) {
		VerifyNotHeld(commit, ducklake_catalog.AttachedChain());
	}
	if (snapshot_id == 0) {
		// the first snapshot of a lineage has none before it
		commit.snapshots_found = true;
		return;
	}
	// an expiry of the snapshot before a commit can remove files the commit emptied, so its feed is whole no longer
	commit.previous_branch_id = commit.chain.OwnerOf(snapshot_id - 1);
	auto snapshots = DuckLakeTransactionState::PickedSnapshots(commit);
	if (commit.revert) {
		lock_guard<mutex> guard(snapshot_tag_lock);
		CheckRevertedSnapshotNotExpired(commit, snapshots.back());
	}
	auto existing = ReadPickedSnapshots(metadata_manager, commit, snapshots);
	if (existing.find(snapshots.back()) == existing.end()) {
		ThrowPreviousExpired(commit);
	}
	commit.snapshots_found = true;
	if (commit.revert) {
		CheckNotReverted(commit);
	}
}

void DuckLakeTransaction::CheckNotReverted(DuckLakePickedCommit &commit) {
	auto snapshot_id = commit.snapshot.snapshot_id;
	auto commits = GetMetadataManager().ReadRevertsAndCompactions(commit, GetSnapshot().snapshot_id);
	{
		lock_guard<mutex> guard(snapshot_tag_lock);
		for (auto &other : state->picked_commits) {
			for (auto id = other.snapshot.snapshot_id; other.revert && id <= other.Last().snapshot.snapshot_id; id++) {
				// the reverts of this transaction are the newest
				commits[DConstants::INVALID_INDEX].reverted_snapshots.insert(id);
			}
		}
	}
	commit.standing_reverts.insert(snapshot_id);
	for (auto &later : commit.range) {
		commit.standing_reverts.insert(later.snapshot.snapshot_id);
	}
	map<idx_t, idx_t> reverted_by;
	for (auto entry = commits.rbegin(); entry != commits.rend(); ++entry) {
		auto other_id = entry->first;
		if (other_id > snapshot_id) {
			for (auto &table_id : entry->second.tables_compacted) {
				commit.compacted_tables[table_id] = other_id;
			}
		}
		if (commit.standing_reverts.find(other_id) != commit.standing_reverts.end()) {
			// a revert stands until a newer one that stands undoes it, the one of this call undoes its own snapshots
			continue;
		}
		for (auto &reverted_id : entry->second.reverted_snapshots) {
			auto standing_id = reverted_by.emplace(reverted_id, other_id).first->second;
			if (!commit.standing_reverts.insert(reverted_id).second) {
				auto reason = standing_id == DConstants::INVALID_INDEX ? "this transaction"
				                                                       : StringUtil::Format("snapshot %d", standing_id);
				// the revert of a revert can bring one back beside another
				reason += standing_id == other_id ? StringUtil::Format(" has reverted snapshot %d already", reverted_id)
				                                  : StringUtil::Format(" and snapshot %d would both revert snapshot %d",
				                                                       other_id, reverted_id);
				ThrowCannotCherryPick(commit, reason);
			}
			commit.standing_reverts.insert(other_id);
		}
	}
}

void DuckLakeTransaction::ReadPickedRange(DuckLakePickedCommit &commit, idx_t end_snapshot_id) {
	auto snapshot_id = commit.snapshot.snapshot_id;
	// the attach of a revert reads no commit above the snapshot of its transaction
	auto last_snapshot_id = commit.revert ? MinValue(end_snapshot_id, GetSnapshot().snapshot_id) : end_snapshot_id;
	// one statement reads the commits and the snapshot before them, the first snapshot of a lineage has none before it
	auto commits =
	    GetMetadataManager().ReadPickedCommits(commit, snapshot_id == 0 ? 0 : snapshot_id - 1, last_snapshot_id);
	// the first commit answers what a call of it alone answers, in that order
	auto first = commits.find(snapshot_id);
	if (first == commits.end()) {
		ThrowNoSnapshotOfBranch(snapshot_id, commit.branch_name);
	}
	commit = std::move(first->second);
	VerifyNotExpired(commit);
	if (!commit.revert) {
		VerifyNotHeld(commit, ducklake_catalog.AttachedChain());
	}
	if (snapshot_id > 0) {
		auto previous = commits.find(snapshot_id - 1);
		if (previous == commits.end() || previous->second.snapshot_expired) {
			ThrowPreviousExpired(commit);
		}
	}
	// the end is told ahead of the commits before it
	if (commits.find(end_snapshot_id) == commits.end()) {
		ThrowNoSnapshotOfBranch(end_snapshot_id, commit.branch_name);
	}
	for (idx_t later_id = snapshot_id + 1; later_id <= end_snapshot_id; later_id++) {
		// a number without a changes row lost both of its rows to an expiry of an older build
		auto later = commits.find(later_id);
		if (later == commits.end()) {
			ThrowNoSnapshotOfBranch(later_id, commit.branch_name);
		}
		VerifyNotExpired(later->second);
		commit.range.push_back(std::move(later->second));
	}
	commit.snapshots_found = true;
	if (commit.revert) {
		CheckNotReverted(commit);
	}
}

void DuckLakeTransaction::CheckPickedSource(const DuckLakePickedCommit &commit) {
	auto &metadata_manager = GetMetadataManager();
	set<pair<idx_t, idx_t>> existing;
	if (commit.snapshots_found) {
		// the rows a commit of the call reads again, the pairs of one commit or the stretch of a range
		vector<pair<idx_t, idx_t>> snapshots;
		vector<string> stretches;
		DuckLakeTransactionState::AddPickedSnapshots(commit, snapshots, stretches);
		existing = ReadPickedSnapshots(metadata_manager, commit, snapshots, stretches);
		if (commit.revert) {
			// the read can miss a row that an expiry in this statement removed, which is no other transaction
			lock_guard<mutex> guard(snapshot_tag_lock);
			for (auto &snapshot : DuckLakeTransactionState::PickedSnapshots(commit)) {
				CheckRevertedSnapshotNotExpired(commit, snapshot);
			}
		}
	}
	if (!commit.revert) {
		// the branches are listed last and told first, a drop or a merge of the branch removes its snapshot rows too
		DuckLakeTransactionState::CheckPickedBranchRow(metadata_manager.LoadBranches(), commit);
	}
	if (commit.snapshots_found) {
		DuckLakeTransactionState::CheckPickedSnapshotRows(commit, existing);
	}
}

void DuckLakeTransaction::PlanPickAlone(ClientContext &context, const string &function_name) {
	if (context.transaction.IsInSharedTransaction()) {
		// the statements of the connections that share a transaction run at one time and in no order
		throw BinderException("%s: not in a transaction that other connections share, call it in a "
		                      "transaction of its own",
		                      function_name);
	}
	lock_guard<mutex> guard(snapshot_tag_lock);
	if (IsRunningQuery(state->pick_query)) {
		// the calls of one statement would run in no order
		throw BinderException("%s: one call per statement, call it again for the next commit", function_name);
	}
	for (auto &entry : state->queries_without_pick) {
		for (auto &bound : entry.second) {
			if (IsRunningQuery(bound)) {
				ThrowPickBeside<BinderException>(function_name, entry.first);
			}
		}
	}
	state->pick_query = DuckLakeClientQuery(context);
	state->pick_function = function_name;
}

bool DuckLakeTransaction::QueryPlannedPick() {
	lock_guard<mutex> guard(snapshot_tag_lock);
	return IsRunningQuery(state->pick_query);
}

void DuckLakeTransaction::BindWithoutPick(ClientContext &context, const string &function_name) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	if (context.transaction.GetActiveQuery() != MAXIMUM_QUERY_ID && state->pick_query.client.lock().get() != &context &&
	    IsRunningQuery(state->pick_query)) {
		// behind the plan of the call a query of another client may run beside it, a client that describes runs none
		ThrowPickBeside<InvalidInputException>(state->pick_function, function_name);
	}
	// a client holds one note a name, a client that is gone holds none
	auto is_replaced = [&](const DuckLakeClientQuery &bound) {
		auto client = bound.client.lock();
		return !client || client.get() == &context;
	};
	auto &queries = state->queries_without_pick[function_name];
	queries.erase(std::remove_if(queries.begin(), queries.end(), is_replaced), queries.end());
	queries.emplace_back(context);
}

void DuckLakeTransaction::BeginPick(const string &function_name) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	state->picks_in_flight[function_name]++;
}

void DuckLakeTransaction::AddPickedCommit(const DuckLakePickedCommit &commit) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	if (commit.revert) {
		// an expiry in the statement of the call can have run since the call read its commit
		for (auto &snapshot : DuckLakeTransactionState::PickedSnapshots(commit)) {
			CheckRevertedSnapshotNotExpired(commit, snapshot);
		}
	}
	state->picked_commits.push_back(commit);
	state->picks_in_flight[commit.FunctionName()]--;
	if (commit.revert) {
		// the commit of a revert keeps the author, message and extra info of its own transaction
		return;
	}
	lock_guard<mutex> info_guard(commit_info_lock);
	// the commits of a range give their info in the order of the range, they hold a snapshot per number
	for (auto snapshot_id = commit.snapshot.snapshot_id; snapshot_id <= commit.Last().snapshot.snapshot_id;
	     snapshot_id++) {
		if (state->commit_info.is_commit_info_set) {
			return;
		}
		// the info counts as set by the user when the picked commit holds an author or a message
		auto commit_info = commit.At(snapshot_id).commit_info;
		commit_info.is_commit_info_set = !commit_info.author.IsNull() || !commit_info.commit_message.IsNull();
		if (!commit_info.is_commit_info_set && !state->commit_info.commit_extra_info.IsNull()) {
			// the extra info of an earlier pick stays until a picked commit holds an author or a message
			continue;
		}
		state->commit_info = commit_info;
	}
}

bool DuckLakeTransaction::HasPickedCommits() const {
	lock_guard<mutex> guard(snapshot_tag_lock);
	return !state->picked_commits.empty();
}

vector<DuckLakeBranchInfo> DuckLakeTransaction::GetBranches() {
	lock_guard<mutex> guard(snapshot_tag_lock);
	vector<DuckLakeBranchInfo> result;
	if (!SupportsBranches()) {
		return result;
	}
	for (auto &branch : GetMetadataManager().LoadBranches()) {
		if (!DuckLakeBranchChain::FindBranch(state->dropped_branches, branch.branch_id)) {
			result.push_back(std::move(branch));
		}
	}
	std::sort(result.begin(), result.end(), [](const DuckLakeBranchInfo &left, const DuckLakeBranchInfo &right) {
		return left.branch_id < right.branch_id;
	});
	result.insert(result.end(), state->new_branches.begin(), state->new_branches.end());
	return result;
}

const vector<DuckLakeBranchInfo> &DuckLakeTransaction::GetNewBranches() const {
	return state->new_branches;
}

vector<DuckLakeBranchInfo> DuckLakeTransaction::GetDroppedBranches() {
	lock_guard<mutex> guard(snapshot_tag_lock);
	return state->dropped_branches;
}

bool DuckLakeTransaction::ResetsBranch(const string &name) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	return state->ResetsBranch(name);
}

vector<DuckLakeSnapshotTagInfo> DuckLakeTransaction::GetSnapshotTags() {
	lock_guard<mutex> guard(snapshot_tag_lock);
	return GetSnapshotTagsInternal();
}

vector<DuckLakeSnapshotTagInfo> DuckLakeTransaction::GetSnapshotTagsInternal(bool with_snapshot_time) {
	auto &metadata_manager = GetMetadataManager();
	vector<DuckLakeSnapshotTagInfo> result;
	for (auto &tag : metadata_manager.GetSnapshotTags(with_snapshot_time)) {
		if (state->dropped_snapshot_tags.find(tag.name) == state->dropped_snapshot_tags.end() &&
		    state->expired_snapshot_tags.find(tag.name) == state->expired_snapshot_tags.end()) {
			result.push_back(std::move(tag));
		}
	}
	if (state->new_snapshot_tags.empty()) {
		return result;
	}
	// the times of the snapshots this transaction tagged, which the view of the attached branch holds
	map<idx_t, Value> snapshot_times;
	if (with_snapshot_time) {
		DuckLakeSnapshotFilter filter;
		filter.has_snapshot_ids = true;
		filter.chain_only = true;
		for (auto &tag : state->new_snapshot_tags) {
			filter.snapshot_ids.push_back(tag.second.snapshot_id);
		}
		for (auto &snapshot : metadata_manager.GetAllSnapshots(filter)) {
			snapshot_times[snapshot.id] = Value::TIMESTAMPTZ(snapshot.time);
		}
	}
	for (auto &tag : state->new_snapshot_tags) {
		auto info = tag.second;
		auto time = snapshot_times.find(info.snapshot_id);
		info.snapshot_time = time == snapshot_times.end() ? Value(LogicalType::TIMESTAMP_TZ) : time->second;
		result.push_back(std::move(info));
	}
	return result;
}

vector<DuckLakeSnapshotInfo> DuckLakeTransaction::ExpirableSnapshots(const DuckLakeSnapshotFilter &filter) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	auto selected = ExpirableSnapshotsInternal(filter);
	VerifyAttachedBranchRow(true);
	return selected;
}

vector<DuckLakeSnapshotInfo> DuckLakeTransaction::ExpirableSnapshotsInternal(const DuckLakeSnapshotFilter &filter) {
	auto protected_snapshots = TaggedSnapshotsInternal();
	// a branch this transaction creates keeps the snapshot it continues from and the tags it reads there
	auto &attached_chain = ducklake_catalog.AttachedChain();
	set<idx_t> pending_forks;
	set<pair<idx_t, idx_t>> parent_forks;
	for (auto &branch : state->new_branches) {
		auto parent_id = branch.parent_id.GetIndex();
		auto fork = branch.parent_branch_snapshot.GetIndex();
		// a new branch row can continue from a snapshot the attached chain does not read
		if (attached_chain.Contains(parent_id, fork)) {
			pending_forks.insert(fork);
		} else if (!state->ResetsBranch(branch.name) ||
		           (branch.parent_named &&
		            DuckLakeBranchChain::FindBranch(state->dropped_branches, branch.name)->branch_id != parent_id)) {
			// a creation keeps the tags it reads through the chain of its parent, a reset to another named branch too
			parent_forks.emplace(parent_id, fork);
		}
	}
	auto branch_protected = GetMetadataManager().GetBranchProtectedSnapshots(ducklake_catalog.AttachedBranchId(),
	                                                                         start_time, pending_forks, parent_forks);
	protected_snapshots.insert(branch_protected.begin(), branch_protected.end());
	// a pick or a revert of this transaction keeps the snapshots of its commits and the one before them
	for (auto &commit : state->picked_commits) {
		for (auto &snapshot : DuckLakeTransactionState::PickedSnapshots(commit)) {
			if (snapshot.first == ducklake_catalog.AttachedBranchId()) {
				protected_snapshots.insert(snapshot.second);
			}
		}
	}
	auto lineage_filter = filter;
	if (ducklake_catalog.SupportsBranching()) {
		// an expiry removes snapshots of the attached branch alone, other branches number theirs alike
		lineage_filter.branch_id = ducklake_catalog.AttachedBranchId();
	}
	vector<DuckLakeSnapshotInfo> result;
	for (auto &snapshot : GetMetadataManager().GetAllSnapshots(lineage_filter)) {
		if (protected_snapshots.find(snapshot.id) == protected_snapshots.end()) {
			result.push_back(std::move(snapshot));
		}
	}
	return result;
}

set<idx_t> DuckLakeTransaction::TaggedSnapshotsInternal() {
	// an expiry removes snapshots of the attached branch, so only the tags naming those protect
	set<idx_t> result;
	auto branch_id = ducklake_catalog.AttachedBranchId();
	for (auto &tag : GetSnapshotTagsInternal(false)) {
		if (!SnapshotTagExpired(tag) && tag.snapshot_branch_id == branch_id) {
			result.insert(tag.snapshot_id);
		}
	}
	return result;
}

vector<DuckLakeSnapshotTagInfo> DuckLakeTransaction::ExpiredSnapshotTagsInternal() {
	// an expiry ends the tags past their time that are rows of the attached branch
	vector<DuckLakeSnapshotTagInfo> result;
	auto branch_id = ducklake_catalog.AttachedBranchId();
	for (auto &tag : GetSnapshotTagsInternal(false)) {
		if (SnapshotTagExpired(tag) && tag.created_branch_id == branch_id) {
			result.push_back(std::move(tag));
		}
	}
	return result;
}

vector<DuckLakeSnapshotInfo> DuckLakeTransaction::ExpireSnapshots(const DuckLakeSnapshotFilter &filter) {
	if (!filter.exclude_latest && filter.older_than.empty() && !filter.has_snapshot_ids) {
		// no criterion selects nothing, while no filter would select every snapshot
		return vector<DuckLakeSnapshotInfo>();
	}
	lock_guard<mutex> guard(snapshot_tag_lock);
	if (GetMetadataManager().CommitsEachStatement()) {
		// expired when the transaction commits, so a rollback keeps the snapshots
		expiry_filters.push_back(filter);
		auto selected = ExpirableSnapshotsInternal(filter);
		VerifyAttachedBranchRow(true);
		return selected;
	}
	if (ducklake_catalog.SupportsSnapshotTags()) {
		// a retry of the commit expires again with what the commits before it changed
		expiry_filters.push_back(filter);
	}
	return ExpireSnapshotsNow(filter);
}

DuckLakeExpiry DuckLakeTransaction::ExpiredSnapshotsForCommit(idx_t attempt, idx_t latest_snapshot_id) {
	lock_guard<mutex> guard(snapshot_tag_lock);
	DuckLakeExpiry result;
	if (attempt == 0 && !GetMetadataManager().CommitsEachStatement()) {
		// the statements expired in the metadata transaction of the first attempt
		bool expired = !expired_in_transaction.empty() || !state->expired_snapshot_tags.empty();
		if (expired && expiry_snapshot_id.GetIndex() != latest_snapshot_id) {
			throw TransactionException(
			    "Transaction conflict: a concurrent commit preceded the commit of the snapshot expiry");
		}
		result.snapshots = expired_in_transaction;
		for (auto &tag : state->expired_snapshot_tags) {
			result.tags.push_back(tag.second);
		}
		return result;
	}
	// expiring deletes inlined rows by their snapshot columns so the catalog version must be current
	GetMetadataManager().GetSnapshot();
	// a retry selects the expired tags again from the latest tags
	state->expired_snapshot_tags.clear();
	map<idx_t, DuckLakeSnapshotInfo> expired;
	for (auto &filter : expiry_filters) {
		for (auto &snapshot : ExpirableSnapshotsInternal(filter)) {
			expired.emplace(snapshot.id, std::move(snapshot));
		}
	}
	for (auto &entry : expired) {
		result.snapshots.push_back(std::move(entry.second));
	}
	result.tags = ExpiredSnapshotTagsInternal();
	return result;
}

vector<DuckLakeSnapshotInfo> DuckLakeTransaction::ExpireSnapshotsNow(const DuckLakeSnapshotFilter &filter) {
	auto &metadata_manager = GetMetadataManager();
	optional_idx latest_snapshot_id;
	if (ExpiresSnapshotsOnCommit()) {
		// read before the snapshots, so a commit they miss is newer than the snapshot the commit checks for
		latest_snapshot_id = metadata_manager.GetSnapshot()->snapshot_id;
	}
	auto expired = ExpirableSnapshotsInternal(filter);
	vector<DuckLakeSnapshotTagInfo> expired_tags;
	if (latest_snapshot_id.IsValid()) {
		expired_tags = ExpiredSnapshotTagsInternal();
	}
	if (expired.empty() && expired_tags.empty()) {
		return expired;
	}
	if (!latest_snapshot_id.IsValid()) {
		// expiring deletes inlined rows by their snapshot columns so the catalog version must be current
		metadata_manager.GetSnapshot();
	}
	if (!expired.empty()) {
		if (!metadata_manager.CommitsEachStatement()) {
			// set first, a failure part way leaves some of the snapshots deleted
			lock_guard<mutex> guard(maintenance_lock);
			expired_in_metadata_transaction = true;
		}
		// the commit deletes the inlined rows, after its snapshot or after it committed
		metadata_manager.DeleteSnapshots(expired, !metadata_manager.CommitsEachStatement());
		if (!metadata_manager.CommitsEachStatement()) {
			snapshots_expired = true;
			if (!ExpiresSnapshotsOnCommit()) {
				// without snapshot tags a retried commit does not expire again
				MarkMetadataWritten();
			}
		}
	}
	if (latest_snapshot_id.IsValid()) {
		if (!expiry_snapshot_id.IsValid()) {
			expiry_snapshot_id = latest_snapshot_id;
		}
		expired_in_transaction.insert(expired_in_transaction.end(), expired.begin(), expired.end());
		for (auto &tag : expired_tags) {
			state->expired_snapshot_tags[tag.name] = tag;
		}
	}
	set<idx_t> expired_ids;
	for (auto &snapshot : expired) {
		ducklake_catalog.InvalidateSchemaCache(snapshot.schema_version);
		expired_ids.insert(snapshot.id);
	}
	if (!expired_ids.empty()) {
		// the change feed skips a rewrite only while its snapshot exists
		metadata_manager.ClearRewriteSnapshotsMemo();
		// the transaction resolved versions it has expired since, and the gap changes what a timestamp reaches
		lock_guard<mutex> guard(snapshot_lock);
		if (!metadata_manager.CommitsEachStatement()) {
			// a catalog that commits each statement deletes them when the transaction commits
			expired_snapshot_ids.insert(expired_ids.begin(), expired_ids.end());
		}
		for (auto entry = snapshot_cache.begin(); entry != snapshot_cache.end();) {
			auto &unit = StructType::GetChildName(entry->first.type(), 0);
			if (expired_ids.find(entry->second.snapshot_id) != expired_ids.end() || unit == "timestamp") {
				entry = snapshot_cache.erase(entry);
			} else {
				entry++;
			}
		}
		// a name the committed rows answered with an expired snapshot is asked again
		for (auto names : {&committed_tag_names, &committed_branch_names}) {
			for (auto entry = names->begin(); entry != names->end();) {
				if (entry->second.IsValid() && expired_ids.find(entry->second.GetIndex()) != expired_ids.end()) {
					entry = names->erase(entry);
				} else {
					entry++;
				}
			}
		}
	}
	return expired;
}

void DuckLakeTransaction::RemoveFilesScheduledForCleanup(const vector<DuckLakeFileForCleanup> &files) {
	auto &metadata_manager = GetMetadataManager();
	metadata_manager.RemoveFilesScheduledForCleanup(files);
	removed_scheduled_files = true;
	MarkMetadataWritten();
	if (snapshots_expired) {
		removed_files_after_expiry = true;
	}
	if (!metadata_manager.CommitsEachStatement()) {
		// a retried commit removes them from the schedule again
		lock_guard<mutex> guard(maintenance_lock);
		cleaned_up_files.insert(cleaned_up_files.end(), files.begin(), files.end());
	}
}

bool DuckLakeTransaction::ExpiredSnapshotsInMetadataTransaction() {
	lock_guard<mutex> guard(maintenance_lock);
	return expired_in_metadata_transaction;
}

bool DuckLakeTransaction::WroteMetadata() {
	return metadata_written || !config_option_undo.empty() || ExpiredSnapshotsInMetadataTransaction();
}

void DuckLakeTransaction::MarkMetadataWritten() {
	if (!GetMetadataManager().CommitsEachStatement()) {
		metadata_written = true;
	}
}

bool DuckLakeTransaction::CreatedCatalog() const {
	return catalog_created;
}

void DuckLakeTransaction::MarkCatalogCreated() {
	catalog_created = !GetMetadataManager().CommitsEachStatement();
}

bool DuckLakeTransaction::MigratedCatalog() const {
	return catalog_migrated;
}

void DuckLakeTransaction::MarkCatalogMigrated() {
	catalog_migrated = !GetMetadataManager().CommitsEachStatement();
}

void DuckLakeTransaction::MarkInlinedDataForDeletion(DuckLakeInlinedTableInfo inlined_table, idx_t flush_snapshot_id,
                                                     bool wrote_files, vector<DuckLakeRehomedEnd> rehomed_ends) {
	lock_guard<mutex> guard(flushed_inlined_lock);
	state->flushed_inlined_tables.push_back(
	    {std::move(inlined_table), flush_snapshot_id, wrote_files, std::move(rehomed_ends)});
}

bool DuckLakeTransaction::InlinedTableFlushed(const Identifier &table_name) {
	lock_guard<mutex> guard(flushed_inlined_lock);
	return state->InlinedTableFlushed(table_name);
}

void DuckLakeTransaction::MarkInlinedFileDeletionsFlushed(TableIndex table_id, idx_t flush_snapshot_id,
                                                          set<DataFileIndex> data_files) {
	lock_guard<mutex> guard(flushed_inlined_lock);
	state->flushed_inlined_file_deletions[table_id] = {flush_snapshot_id, std::move(data_files)};
}

bool DuckLakeTransaction::InlinedFileDeletionsFlushed(TableIndex table_id) {
	lock_guard<mutex> guard(flushed_inlined_lock);
	return state->flushed_inlined_file_deletions.count(table_id) > 0;
}

void DuckLakeTransaction::MarkBranchFlush(ClientContext &context) {
	// the changes stand under locks of their own and are read in front of the lock of the flush
	bool changes_made = ChangesMade();
	// another connection of a shared transaction may still read what it listed
	bool shared = context.transaction.IsInSharedTransaction();
	auto query = GetActiveQuery();
	lock_guard<mutex> guard(flushed_inlined_lock);
	bool beside_listing = state->holds_branch_listing && (shared || state->branch_listing_query == query);
	if (changes_made || beside_listing || state->holds_branch_flush) {
		ThrowBranchFlushNotAlone();
	}
	state->holds_branch_flush = true;
}

bool DuckLakeTransaction::HoldsBranchFlush() {
	lock_guard<mutex> guard(flushed_inlined_lock);
	return state->holds_branch_flush;
}

void DuckLakeTransaction::MarkBranchListing() {
	if (!ducklake_catalog.OnBranch()) {
		return;
	}
	auto query = GetActiveQuery();
	lock_guard<mutex> guard(flushed_inlined_lock);
	if (state->holds_branch_flush) {
		ThrowBranchFlushNotAlone();
	}
	state->holds_branch_listing = true;
	state->branch_listing_query = query;
}

void DuckLakeTransaction::MarkUnlistedFileDeletions(TableIndex table_id) {
	lock_guard<mutex> guard(flushed_inlined_lock);
	state->unlisted_file_deletions.insert(table_id);
}

unique_ptr<QueryResult> DuckLakeTransaction::ExecuteRaw(string query) {
	auto &connection = GetConnection();
	auto start = std::chrono::steady_clock::now();
	auto result = connection.Query(query);
	ReportMetadataQuery(query, std::chrono::steady_clock::now() - start);
	return std::move(result);
}

unique_ptr<QueryResult> DuckLakeTransaction::ExecuteRawAtHead(string query) {
	{
		lock_guard<mutex> lock(connection_lock);
		if (!head_connection) {
			head_connection = NewMetadataConnection();
		}
	}
	auto start = std::chrono::steady_clock::now();
	auto result = head_connection->Query(query);
	ReportMetadataQuery(query, std::chrono::steady_clock::now() - start);
	return std::move(result);
}

unique_ptr<QueryResult> DuckLakeTransaction::ExecuteStatement(unique_ptr<SQLStatement> statement) {
	auto &connection = GetConnection();
	auto query = statement->query;
	auto start = std::chrono::steady_clock::now();
	auto result = connection.Query(std::move(statement));
	ReportMetadataQuery(query, std::chrono::steady_clock::now() - start);
	return std::move(result);
}

void DuckLakeTransaction::ReportMetadataQuery(const string &query, std::chrono::steady_clock::duration elapsed) {
	auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
	auto &catalog_name = ducklake_catalog.GetName().GetIdentifierName();

	auto caller_context = starting_context.lock();
	if (caller_context) {
		DUCKDB_LOG(*caller_context, DuckLakeMetadataLogType, catalog_name, query, elapsed_ms);
	} else {
		// LCOV_EXCL_START
		DUCKDB_LOG(db, DuckLakeMetadataLogType, catalog_name, query, elapsed_ms);
		// LCOV_EXCL_STOP
	}

	auto &cb = ducklake_catalog.GetQueryCallback();
	if (cb) {
		// LCOV_EXCL_START
		cb(query, elapsed);
		// LCOV_EXCL_STOP
	}
}

Catalog &DuckLakeTransaction::GetMetadataCatalog() {
	auto &metadata_context = *GetConnection().context;
	auto &db_manager = DatabaseManager::Get(metadata_context);
	auto metadb = db_manager.GetDatabase(metadata_context, ducklake_catalog.MetadataDatabaseName());
	return metadb->GetCatalog();
}

Identifier DuckLakeTransaction::GetDefaultSchemaName() {
	auto default_schema = GetMetadataCatalog().GetDefaultSchema();
	if (!default_schema) {
		// LCOV_EXCL_START
		throw InvalidInputException("DuckLake metadata catalog %s has no default schema, set METADATA_SCHEMA "
		                            "explicitly in ATTACH",
		                            ducklake_catalog.MetadataDatabaseName());
		// LCOV_EXCL_STOP
	}
	return *default_schema;
}

DuckLakeSnapshot DuckLakeTransaction::GetLatestSnapshot() {
	lock_guard<mutex> guard(snapshot_lock);
	if (!snapshot) {
		// no snapshot loaded yet for this transaction - load it
		snapshot = metadata_manager->GetSnapshot();
		metadata_view.SetNewestSnapshot(*snapshot);
	} else if (branch_checked_query != GetActiveQuery()) {
		// a later statement checks the row of the attached branch once
		VerifyAttachedBranchRow();
	}
	branch_checked_query = GetActiveQuery();
	return *snapshot;
}

void DuckLakeTransaction::VerifyAttachedBranchRow(bool allow_missing) {
	VerifyAttachedBranchRowIn(nullptr, allow_missing);
}

void DuckLakeTransaction::VerifyAttachedBranchRowIn(optional_ptr<const vector<DuckLakeBranchInfo>> listed,
                                                    bool allow_missing) {
	if (!ducklake_catalog.OnBranch() || metadata_manager->IsRemote() || !metadata_manager->ShowsConcurrentCommits()) {
		return;
	}
	// a read that shows the commits of others follows its chain to main at the fork once its row is gone
	vector<DuckLakeBranchInfo> loaded;
	if (!listed) {
		loaded = metadata_manager->LoadBranches();
		listed = loaded;
	}
	auto &branches = *listed;
	if (!DuckLakeBranchChain::FindBranch(branches, ducklake_catalog.AttachedBranchId())) {
		ducklake_catalog.VerifyAttachedBranch(branches, allow_missing);
	}
}

void DuckLakeTransaction::SetSnapshot(DuckLakeSnapshot new_snapshot) {
	lock_guard<mutex> guard(snapshot_lock);
	snapshot = make_uniq<DuckLakeSnapshot>(new_snapshot);
}

DuckLakeSnapshot DuckLakeTransaction::GetCommittedSnapshot() const {
	return committed_snapshot;
}

const ducklake_entry_oids_t &DuckLakeTransaction::GetCommittedEntryOids() const {
	return state->committed_entry_oids;
}

const vector<DuckLakeConfigOption> &DuckLakeTransaction::GetCommittedTableOptions() const {
	return state->committed_table_options;
}

DuckLakeSnapshot DuckLakeTransaction::GetSnapshot() {
	auto catalog_snapshot = ducklake_catalog.CatalogSnapshot();
	if (catalog_snapshot) {
		// the catalog was opened at a specific snapshot - load that snapshot
		return GetSnapshot(catalog_snapshot);
	}
	return GetLatestSnapshot();
}

idx_t DuckLakeTransaction::GetNewestVisibleSnapshotId() {
	return GetLatestSnapshot().snapshot_id;
}

DuckLakeTableBlocks::MetadataView DuckLakeTransaction::GetMetadataView() {
	lock_guard<mutex> guard(snapshot_lock);
	return metadata_view;
}

DuckLakeTableBlocks::MetadataView DuckLakeTransaction::ReadMetadataView() {
	lock_guard<mutex> guard(snapshot_lock);
	auto &newest_snapshot_id = metadata_view.newest_snapshot_id;
	if (!newest_snapshot_id.IsValid()) {
		metadata_view.SetNewestSnapshot(*metadata_manager->GetSnapshot());
	}
	metadata_view.has_own_expiry = ExpiredSnapshotsInMetadataTransaction();
	auto &expired_snapshots = metadata_view.expired_snapshots;
	if (ducklake_catalog.RecordsExpiredSnapshots() && !ducklake_catalog.OnBranch()) {
		// an expiry of a 2.0 catalog commits a snapshot to main, so the newest one shows it there
		expired_snapshots = 0;
	} else if (!expired_snapshots.IsValid() && !metadata_view.has_own_expiry) {
		expired_snapshots = metadata_manager->CountExpiredSnapshots(newest_snapshot_id.GetIndex());
	}
	return metadata_view;
}

idx_t DuckLakeTransaction::GetBlockLoads(idx_t schema_version) {
	lock_guard<mutex> guard(snapshot_lock);
	auto loads = block_loads.find(schema_version);
	return block_load_query == GetActiveQuery() && loads != block_loads.end() ? loads->second : 0;
}

void DuckLakeTransaction::CountBlockLoad(idx_t schema_version) {
	lock_guard<mutex> guard(snapshot_lock);
	auto query = GetActiveQuery();
	if (block_load_query != query) {
		block_load_query = query;
		block_loads.clear();
	}
	block_loads[schema_version]++;
}

void DuckLakeTransaction::ResetMetadataView() {
	metadata_view = DuckLakeTableBlocks::MetadataView();
	metadata_view.id = ducklake_catalog.GetNewMetadataViewId();
	metadata_view.ended_loads = ducklake_catalog.GetEndedTableLoads();
}

bool DuckLakeTransaction::HasLatestSnapshot() {
	lock_guard<mutex> guard(snapshot_lock);
	return snapshot != nullptr;
}

optional_idx DuckLakeTransaction::ResolveChangedSnapshotName(const string &name) {
	auto local_tag = state->new_snapshot_tags.find(name);
	if (local_tag != state->new_snapshot_tags.end()) {
		return local_tag->second.snapshot_id;
	}
	auto pending = DuckLakeBranchChain::FindBranch(state->new_branches, name);
	bool tag_gone = state->dropped_snapshot_tags.find(name) != state->dropped_snapshot_tags.end() ||
	                state->expired_snapshot_tags.find(name) != state->expired_snapshot_tags.end();
	bool branch_gone = DuckLakeBranchChain::FindBranch(state->dropped_branches, name);
	if (!pending && !tag_gone && !branch_gone) {
		return optional_idx();
	}
	if (metadata_manager->IsRemote()) {
		// a REST catalog changes no tags and cannot list them, the name is a branch of this transaction
		throw NotImplementedException("A DuckLake REST catalog does not read branch \"%s\" by its name in the "
		                              "transaction that creates or drops it: commit first",
		                              name);
	}
	// a live tag answers first, what this transaction dropped under the name gives way to the other kind
	optional_idx resolved;
	if (!tag_gone) {
		// the committed answer is kept, a concurrent commit can change it
		auto tag = committed_tag_names.find(name);
		if (tag == committed_tag_names.end()) {
			tag = committed_tag_names.emplace(name, metadata_manager->ResolveSnapshotTagName(name)).first;
		}
		resolved = tag->second;
	}
	if (!resolved.IsValid() && pending) {
		// a new branch row can continue from a snapshot the attached chain does not read
		auto &attached_chain = ducklake_catalog.AttachedChain();
		if (!attached_chain.Contains(pending->parent_id.GetIndex(), pending->parent_branch_snapshot.GetIndex())) {
			DuckLakeMetadataManager::ThrowBranchNotAttached(name);
		}
		resolved = pending->parent_branch_snapshot;
	}
	if (!resolved.IsValid() && !branch_gone) {
		auto branch = committed_branch_names.find(name);
		if (branch == committed_branch_names.end()) {
			// the tags are not asked again, the tag this transaction dropped or expired can still be listed
			auto head = metadata_manager->ResolveBranchName(name, GetNewestVisibleSnapshotId(), false);
			branch = committed_branch_names.emplace(name, head).first;
		}
		resolved = branch->second;
	}
	if (!resolved.IsValid()) {
		metadata_manager->ThrowUnknownSnapshotName(name);
	}
	return resolved;
}

Value DuckLakeTransaction::GetLookupVersion(const Value &version) const {
	// a REST catalog sends a version of any type as its text
	return metadata_manager->IsRemote() ? Value(version.ToString()) : version;
}

DuckLakeSnapshot DuckLakeTransaction::GetSnapshot(optional_ptr<BoundAtClause> at_clause, SnapshotBound bound,
                                                  optional_ptr<ClientContext> context) {
	if (!at_clause) {
		// no AT-clause - get the latest snapshot
		return GetSnapshot();
	}
	auto &version = at_clause->GetValue();
	DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(version);
	auto lookup_version = GetLookupVersion(version);
	if (at_clause->Unit() == "version" && lookup_version.type().id() == LogicalTypeId::VARCHAR &&
	    !DuckLakeUtil::TryParseSnapshotId(lookup_version)) {
		// the tags and branches this transaction changed are not in the metadata yet
		auto &name = StringValue::Get(lookup_version);
		lock_guard<mutex> tag_guard(snapshot_tag_lock);
		auto changed_snapshot = ResolveChangedSnapshotName(name);
		if (changed_snapshot.IsValid()) {
			BoundAtClause local_clause("version", Value::BIGINT(NumericCast<int64_t>(changed_snapshot.GetIndex())));
			return GetSnapshot(&local_clause, bound, context);
		}
	}
	// snapshots committed after the transaction started are not visible to it
	auto newest_snapshot_id = GetNewestVisibleSnapshotId();
	// construct a struct value from the AT clause and the bound in the form of {"unit": value, "bound": bound}
	// this is used as a caching key for the snapshot, as a timestamp resolves to another snapshot per bound
	child_list_t<Value> values;
	values.push_back(make_pair(Identifier(at_clause->Unit()), version));
	if (at_clause->Unit() != "version") {
		// a version is the same snapshot for both bounds
		values.push_back(make_pair(Identifier("bound"), Value::UTINYINT(static_cast<uint8_t>(bound))));
	}
	auto snapshot_value = Value::STRUCT(std::move(values));

	// time travel by timestamp refuses times before expired snapshots, which the catalog records from DuckLake 2.0 on
	// a remote metadata manager checks this when it finds the snapshot
	bool check_expired = bound == SnapshotBound::TIME_TRAVEL && at_clause->Unit() == "timestamp" &&
	                     ducklake_catalog.RecordsExpiredSnapshots() && !metadata_manager->IsRemote();
	lock_guard<mutex> guard(snapshot_lock);
	auto entry = snapshot_cache.find(snapshot_value);
	if (entry != snapshot_cache.end()) {
		if (check_expired && metadata_manager->ShowsConcurrentCommits()) {
			// a concurrent expiry may be visible to the next metadata read
			metadata_manager->CheckSnapshotAfterExpiredGap(entry->second, version, newest_snapshot_id,
			                                               expired_snapshot_ids);
		}
		// we already found this snapshot - return it
		return entry->second;
	}
	// find the snapshot and cache it
	auto result_snapshot = *metadata_manager->GetSnapshot(*at_clause, bound, newest_snapshot_id, context);
	if (check_expired) {
		metadata_manager->CheckSnapshotAfterExpiredGap(result_snapshot, version, newest_snapshot_id,
		                                               expired_snapshot_ids);
	}
	// a change feed start after the newest snapshot is not a snapshot that AT clauses can read
	if (result_snapshot.snapshot_id <= newest_snapshot_id) {
		snapshot_cache.insert(make_pair(std::move(snapshot_value), result_snapshot));
	}
	return result_snapshot;
}

idx_t DuckLakeTransaction::GetLocalCatalogId() {
	return local_catalog_id++;
}

idx_t DuckLakeTransaction::ReadNextColumnId(TableIndex table_id) {
	lock_guard<mutex> guard(next_column_id_lock);
	auto entry = state->next_column_ids.find(table_id);
	if (entry == state->next_column_ids.end()) {
		entry = state->next_column_ids.emplace(table_id, metadata_manager->GetNextColumnId(table_id)).first;
	}
	return entry->second;
}

optional_idx DuckLakeTransaction::NumberedFrom(const DuckLakeTableEntry &table) {
	lock_guard<mutex> guard(next_column_id_lock);
	return state->NumberedFrom(table);
}

bool DuckLakeTransaction::HasTransactionLocalInserts(TableIndex table_id) const {
	return state->local_changes.HasTransactionLocalInserts(table_id);
}

bool DuckLakeTransaction::HasTransactionInlinedData(TableIndex table_id) const {
	return state->local_changes.HasTransactionInlinedData(table_id);
}

void DuckLakeTransaction::AddPendingFile(const string &path) {
	state->local_changes.AddPendingFile(path);
}

void DuckLakeTransaction::AddMovedFile(const string &path) {
	state->local_changes.AddMovedFile(path);
}

void DuckLakeTransaction::GetWrittenFiles(vector<string> &result) const {
	state->GetWrittenFiles(result, true);
}

vector<DuckLakeDataFile> DuckLakeTransaction::GetTransactionLocalFiles(TableIndex table_id) const {
	return state->local_changes.GetTransactionLocalFiles(table_id);
}

shared_ptr<DuckLakeInlinedData> DuckLakeTransaction::GetTransactionLocalInlinedData(ClientContext &context,
                                                                                    TableIndex table_id) const {
	return state->local_changes.GetTransactionLocalInlinedData(context, table_id);
}

LocalFileDropResult DuckLakeTransaction::TryDropTransactionLocalFile(ClientContext &context, TableIndex table_id,
                                                                     const string &path) {
	return state->local_changes.TryDropTransactionLocalFile(context, table_id, path);
}

void DuckLakeTransaction::AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files) {
	if (files.empty()) {
		return;
	}
	state->local_changes.AppendFiles(table_id, std::move(files));
}

void DuckLakeTransaction::AppendInlinedData(ClientContext &context, TableIndex table_id,
                                            unique_ptr<DuckLakeInlinedData> new_data) {
	state->local_changes.AppendInlinedData(context, table_id, std::move(new_data));
}

void DuckLakeTransaction::SetRequiresNewInlinedTable(bool requires_new) {
	requires_new_inlined_table = requires_new;
}

bool DuckLakeTransaction::GetRequiresNewInlinedTable() const {
	return requires_new_inlined_table;
}

void DuckLakeTransaction::AddNewInlinedDeletes(TableIndex table_id, const Identifier &table_name,
                                               set<idx_t> new_deletes) {
	if (new_deletes.empty()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	state->local_changes.AddNewInlinedDeletes(table_id, table_name, std::move(new_deletes));
}

void DuckLakeTransaction::DeleteFromLocalInlinedData(ClientContext &context, DuckLakeTableEntry &table,
                                                     set<idx_t> new_deletes) {
	state->local_changes.DeleteFromLocalInlinedData(context, table, std::move(new_deletes));
}

void DuckLakeTransaction::AddColumnToLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                      const LogicalType &new_column_type, FieldIndex new_field_index,
                                                      const Value &default_value) {
	state->local_changes.AddColumnToLocalInlinedData(context, table_id, new_column_type, new_field_index,
	                                                 default_value);
}

void DuckLakeTransaction::RemoveColumnFromLocalInlinedData(ClientContext &context, TableIndex table_id,
                                                           LogicalIndex removed_column_index,
                                                           const DuckLakeFieldId &field_id) {
	state->local_changes.RemoveColumnFromLocalInlinedData(context, table_id, removed_column_index, field_id);
}

optional_ptr<DuckLakeInlinedDataDeletes> DuckLakeTransaction::GetInlinedDeletes(TableIndex table_id,
                                                                                const Identifier &table_name) const {
	return state->local_changes.GetInlinedDeletes(table_id, table_name);
}

void DuckLakeTransaction::AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes) {
	state->local_changes.AddNewInlinedFileDeletes(table_id, file_id, std::move(new_deletes));
}

void DuckLakeTransaction::AddDeletes(ClientContext &context, TableIndex table_id, vector<DuckLakeDeleteFile> files) {
	state->local_changes.AddDeletes(context, table_id, std::move(files));
}

bool DuckLakeTransaction::AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry) {
	return state->local_changes.AddCompaction(table_id, std::move(entry));
}

set<DataFileIndex> DuckLakeTransaction::GetCompactedFiles(TableIndex table_id) const {
	return state->local_changes.GetCompactedFiles(table_id);
}

bool DuckLakeTransaction::HasLocalDeletes(TableIndex table_id) const {
	return state->local_changes.HasLocalDeletes(table_id);
}

bool DuckLakeTransaction::HasLocalDeleteForFile(TableIndex table_id, const string &path) const {
	return state->local_changes.HasLocalDeleteForFile(table_id, path);
}

bool DuckLakeTransaction::HasAnyLocalChanges(TableIndex table_id) const {
	if (state->local_changes.HasAnyLocalChanges(table_id)) {
		return true;
	}
	return state->tables_deleted_from.find(table_id) != state->tables_deleted_from.end();
}

bool DuckLakeTransaction::FilesMayHaveChanged(TableIndex table_id) const {
	return HasAnyLocalChanges(table_id) || metadata_transaction_ever_released ||
	       metadata_manager->CommitsEachStatement() || metadata_manager->MetadataCatalogIsReadCommitted();
}

bool DuckLakeTransaction::GetLocalDeleteFile(TableIndex table_id, const string &path,
                                             DuckLakeDeleteFile &result) const {
	return state->local_changes.GetLocalDeleteFile(table_id, path, result);
}

bool DuckLakeTransaction::GetLocalDeleteForFile(TableIndex table_id, const string &path, DuckLakeFileData &result,
                                                optional_idx &begin_snapshot) const {
	return state->local_changes.GetLocalDeleteForFile(table_id, path, result, begin_snapshot);
}

bool DuckLakeTransaction::HasLocalInlinedFileDeletes(TableIndex table_id) const {
	return state->local_changes.HasLocalInlinedFileDeletes(table_id);
}

void DuckLakeTransaction::GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id,
                                                            set<idx_t> &result) const {
	state->local_changes.GetLocalInlinedFileDeletesForFile(table_id, file_id, result);
}

void DuckLakeTransaction::TransactionLocalDelete(ClientContext &context, TableIndex table_id,
                                                 const string &data_file_path, DuckLakeDeleteFile delete_file) {
	state->local_changes.TransactionLocalDelete(context, table_id, data_file_path, std::move(delete_file));
}

DuckLakeTransaction &DuckLakeTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<DuckLakeTransaction>();
}

void DuckLakeTransaction::CreateEntry(unique_ptr<CatalogEntry> entry) {
	if (ducklake_catalog.OnBranch()) {
		ducklake_catalog.ThrowUnsupportedOnBranch("schema changes");
	}
	if (entry->name.empty()) {
		// only a column can have an empty name
		throw CatalogException("Empty %s name not supported", CatalogTypeToString(entry->type));
	}
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	auto &set = GetOrCreateTransactionLocalEntries(*entry);
	if (entry->type == CatalogType::SCHEMA_ENTRY) {
		auto key = entry->Cast<DuckLakeSchemaEntry>().PathKey();
		set.CreateEntry(key, std::move(entry));
		return;
	}
	metadata_manager->OnEntryChanged(*entry);
	set.CreateEntry(std::move(entry));
}

void DuckLakeTransaction::DropSchema(DuckLakeSchemaEntry &schema) {
	auto &new_schemas = state->new_schemas;
	auto schema_id = schema.GetSchemaId();
	if (schema_id.IsTransactionLocal()) {
		// schema is transaction-local - drop it from the transaction local changes
		if (!new_schemas) {
			throw InternalException("Dropping a transaction local table that does not exist?");
		}
		new_schemas->DropEntry(schema.PathKey());
		if (new_schemas->GetEntries().empty()) {
			// we have dropped all schemas created in this transaction - clear it
			new_schemas.reset();
		}
	} else {
		state->dropped_schemas.insert(make_pair(schema.GetSchemaId(), reference<DuckLakeSchemaEntry>(schema)));
	}
}

static void DropLocalEntry(map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> &local_entries, SchemaIndex schema_id,
                           const Identifier &name) {
	auto schema_entry = local_entries.find(schema_id);
	if (schema_entry == local_entries.end()) {
		throw InternalException("Dropping a transaction local entry %s that does not exist", name);
	}
	schema_entry->second->DropEntry(name);
	if (schema_entry->second->GetEntries().empty()) {
		local_entries.erase(schema_entry);
	}
}

void DuckLakeTransaction::DropTable(ClientContext &context, DuckLakeTableEntry &table) {
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	auto table_id = table.GetTableId();
	if (table.IsTransactionLocal()) {
		DropLocalEntry(state->new_tables, table.GetSchemaId(), table.name);
		// if we have written any files for this table - clean them up
		if (state->files_owned_by_client) {
			state->local_changes.Forget(table_id);
		} else {
			state->local_changes.CleanupFiles(context, table_id);
		}
	}

	// The table exists before the transaction, drop the table anyway.
	if (!IsTransactionLocal(table_id.index)) {
		state->renamed_tables.erase(table_id);
		state->dropped_tables.insert(table_id);
	}
}

void DuckLakeTransaction::DropView(DuckLakeViewEntry &view) {
	auto view_id = view.GetViewId();
	if (view.IsTransactionLocal()) {
		DropLocalEntry(state->new_tables, view.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId(), view.name);
	}

	// The view exists before the transaction, drop the view anyway.
	if (!IsTransactionLocal(view_id.index)) {
		state->renamed_views.erase(view_id);
		state->dropped_views.insert(view_id);
	}
}

void DuckLakeTransaction::DropScalarMacro(DuckLakeScalarMacroEntry &macro) {
	state->dropped_scalar_macros.insert(macro.GetIndex());
}

void DuckLakeTransaction::DropTableMacro(DuckLakeTableMacroEntry &macro) {
	state->dropped_table_macros.insert(macro.GetIndex());
}

void DuckLakeTransaction::DropFile(TableIndex table_id, DataFileIndex data_file_id, string path, idx_t row_count,
                                   idx_t file_size_bytes) {
	state->tables_deleted_from.insert(table_id);
	auto inserted = state->dropped_files.emplace(data_file_id, path);
	if (!inserted.second) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	metadata_manager->OnDropFile(table_id, data_file_id, path, row_count, file_size_bytes);
	auto &stats = state->dropped_file_stats[table_id];
	stats.row_count += row_count;
	stats.file_size_bytes += file_size_bytes;
}

void DuckLakeTransaction::MarkDeleteAttempted(TableIndex table_id) {
	lock_guard<mutex> guard(delete_attempted_lock);
	state->tables_delete_attempted.insert(table_id);
}

bool DuckLakeTransaction::HasDroppedFiles() const {
	return !state->dropped_files.empty();
}

const map<DataFileIndex, string> &DuckLakeTransaction::GetDroppedFiles() const {
	return state->dropped_files;
}

const set<TableIndex> &DuckLakeTransaction::GetTablesDeletedFrom() const {
	return state->tables_deleted_from;
}

const set<TableIndex> &DuckLakeTransaction::GetTablesDeleteAttempted() const {
	return state->tables_delete_attempted;
}

const vector<FlushedInlinedTableInfo> &DuckLakeTransaction::GetFlushedInlinedTables() const {
	return state->flushed_inlined_tables;
}

const map<TableIndex, FlushedInlinedFileDeletions> &DuckLakeTransaction::GetFlushedInlinedFileDeletions() const {
	return state->flushed_inlined_file_deletions;
}

bool DuckLakeTransaction::FileIsDropped(DataFileIndex file_id) const {
	return state->dropped_files.find(file_id) != state->dropped_files.end();
}

void DuckLakeTransaction::DropEntry(ClientContext &context, CatalogEntry &entry) {
	if (ducklake_catalog.OnBranch()) {
		ducklake_catalog.ThrowUnsupportedOnBranch("schema changes");
	}
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	metadata_manager->OnDropEntry(entry);
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		DropTable(context, entry.Cast<DuckLakeTableEntry>());
		break;
	case CatalogType::VIEW_ENTRY:
		DropView(entry.Cast<DuckLakeViewEntry>());
		break;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto macro_schema_id = entry.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId();
		auto local_entry = GetTransactionLocalEntry(entry.type, macro_schema_id, entry.name);
		if (local_entry) {
			DropLocalEntry(GetNewMacroMap(entry.type), macro_schema_id, entry.name);
		} else if (entry.type == CatalogType::MACRO_ENTRY) {
			DropScalarMacro(entry.Cast<DuckLakeScalarMacroEntry>());
		} else {
			DropTableMacro(entry.Cast<DuckLakeTableMacroEntry>());
		}
		break;
	}
	case CatalogType::SCHEMA_ENTRY:
		DropSchema(entry.Cast<DuckLakeSchemaEntry>());
		break;
	default:
		throw InternalException("Unsupported type for drop");
	}
}

bool DuckLakeTransaction::IsDeleted(CatalogEntry &entry) {
	auto &s = *state;
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_entry = entry.Cast<DuckLakeTableEntry>();
		return s.dropped_tables.find(table_entry.GetTableId()) != s.dropped_tables.end();
	}
	case CatalogType::VIEW_ENTRY: {
		auto &view_entry = entry.Cast<DuckLakeViewEntry>();
		return s.dropped_views.find(view_entry.GetViewId()) != s.dropped_views.end();
	}
	case CatalogType::MACRO_ENTRY: {
		auto &macro_entry = entry.Cast<DuckLakeScalarMacroEntry>();
		return s.dropped_scalar_macros.find(macro_entry.GetIndex()) != s.dropped_scalar_macros.end();
	}
	case CatalogType::TABLE_MACRO_ENTRY: {
		auto &macro_entry = entry.Cast<DuckLakeTableMacroEntry>();
		return s.dropped_table_macros.find(macro_entry.GetIndex()) != s.dropped_table_macros.end();
	}
	case CatalogType::SCHEMA_ENTRY: {
		auto &schema_entry = entry.Cast<DuckLakeSchemaEntry>();
		return s.dropped_schemas.find(schema_entry.GetSchemaId()) != s.dropped_schemas.end();
	}
	default:
		throw InternalException("Catalog type not supported for IsDeleted");
	}
}

bool DuckLakeTransaction::IsRenamed(CatalogEntry &entry) {
	auto &s = *state;
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &table_entry = entry.Cast<DuckLakeTableEntry>();
		return s.renamed_tables.find(table_entry.GetTableId()) != s.renamed_tables.end();
	}
	case CatalogType::VIEW_ENTRY: {
		auto &view_entry = entry.Cast<DuckLakeViewEntry>();
		return s.renamed_views.find(view_entry.GetViewId()) != s.renamed_views.end();
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::SCHEMA_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY: {
		return false;
	}
	default:
		throw InternalException("Catalog type not supported for IsRenamed");
	}
}

bool DuckLakeTransaction::HidesTable(TableIndex table_id) const {
	return state->dropped_tables.find(table_id) != state->dropped_tables.end() ||
	       state->renamed_tables.find(table_id) != state->renamed_tables.end();
}

void DuckLakeTransaction::AlterEntry(CatalogEntry &entry, unique_ptr<CatalogEntry> new_entry) {
	if (ducklake_catalog.OnBranch()) {
		ducklake_catalog.ThrowUnsupportedOnBranch("schema changes");
	}
	catalog_version = ducklake_catalog.GetNewUncommittedCatalogVersion();
	if (!new_entry) {
		return;
	}
	metadata_manager->OnEntryChanged(*new_entry);
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		AlterEntryInternal(entry.Cast<DuckLakeTableEntry>(), std::move(new_entry));
		break;
	case CatalogType::VIEW_ENTRY:
		AlterEntryInternal(entry.Cast<DuckLakeViewEntry>(), std::move(new_entry));
		break;
	default:
		throw NotImplementedException("Unsupported catalog type for AlterEntry");
	}
}

static void HandleRenameOldEntry(DuckLakeCatalogSet &entries, const Identifier &old_name, const Identifier &new_name,
                                 TableIndex id, bool entry_is_transaction_local, set<TableIndex> &renamed_set,
                                 const set<TableIndex> &dropped_set) {
	if (!IsTransactionLocal(id) && !entry_is_transaction_local) {
		// first rename of a committed entry that was untouched earlier in this transaction
		// Invariant: an id cannot be both renamed and dropped in the same transaction.
		D_ASSERT(dropped_set.find(id) == dropped_set.end());
		renamed_set.insert(id);
		return;
	}
	// changes made earlier in this transaction must still commit under the new name, but when the
	// name does not change they are already chained under it and the drop would take them with it
	if (old_name != new_name) {
		auto dropped = entries.DropEntry(old_name);
		auto new_entry_ptr = entries.GetEntry(new_name);
		if (new_entry_ptr && dropped) {
			new_entry_ptr->SetChild(std::move(dropped));
		}
	}
	if (!IsTransactionLocal(id)) {
		// committed entry that was altered earlier in this transaction - the old row still needs closing
		renamed_set.insert(id);
	}
}

void DuckLakeTransaction::AlterEntryInternal(DuckLakeTableEntry &table, unique_ptr<CatalogEntry> new_entry) {
	auto &new_table = new_entry->Cast<DuckLakeTableEntry>();
	state->local_changes.SetOutdatedStatsTable(table.GetTableId(), new_table);
	auto &entries = GetOrCreateTransactionLocalEntries(table);
	entries.CreateEntry(std::move(new_entry));
	switch (new_table.GetLocalChange().type) {
	case LocalChangeType::RENAMED: {
		HandleRenameOldEntry(entries, table.name, new_table.name, table.GetTableId(), table.IsTransactionLocal(),
		                     state->renamed_tables, state->dropped_tables);
		break;
	}
	case LocalChangeType::ADD_COLUMN:
	case LocalChangeType::CHANGE_COLUMN_TYPE: {
		auto new_fields = new_table.GetNewFields(table);
		if (!new_fields.empty()) {
			state->local_changes.AddFieldsToLocalFiles(table.GetTableId(), new_table, new_fields);
		}
		break;
	}
	case LocalChangeType::SET_PARTITION_KEY:
	case LocalChangeType::SET_COMMENT:
	case LocalChangeType::SET_COLUMN_COMMENT:
	case LocalChangeType::SET_NULL:
	case LocalChangeType::DROP_NULL:
	case LocalChangeType::RENAME_COLUMN:
	case LocalChangeType::REMOVE_COLUMN:
	case LocalChangeType::SET_DEFAULT:
	case LocalChangeType::SET_SORT_KEY:
		break;
	default:
		throw NotImplementedException("Alter type not supported in DuckLakeTransaction::AlterEntry");
	}
}

void DuckLakeTransaction::AlterEntryInternal(DuckLakeViewEntry &view, unique_ptr<CatalogEntry> new_entry) {
	auto &new_view = new_entry->Cast<DuckLakeViewEntry>();
	auto &entries = GetOrCreateTransactionLocalEntries(view);
	entries.CreateEntry(std::move(new_entry));
	switch (new_view.GetLocalChange().type) {
	case LocalChangeType::RENAMED: {
		HandleRenameOldEntry(entries, view.name, new_view.name, view.GetViewId(), view.IsTransactionLocal(),
		                     state->renamed_views, state->dropped_views);
		break;
	}
	case LocalChangeType::SET_COMMENT:
	case LocalChangeType::SET_COLUMN_COMMENT:
		break;
	default:
		throw NotImplementedException("Alter type not supported in DuckLakeTransaction::AlterEntry");
	}
}

optional_ptr<map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>>>
DuckLakeTransaction::GetLocalEntryMap(CatalogType catalog_type) const {
	switch (catalog_type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return state->new_tables;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return GetNewMacroMap(catalog_type);
	default:
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
}

DuckLakeCatalogSet &DuckLakeTransaction::GetOrCreateTransactionLocalEntries(CatalogEntry &entry) {
	auto catalog_type = entry.type;
	if (catalog_type == CatalogType::SCHEMA_ENTRY) {
		auto &new_schemas = state->new_schemas;
		if (!new_schemas) {
			new_schemas = make_uniq<DuckLakeCatalogSet>();
		}
		return *new_schemas;
	}
	auto schema_id = entry.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId();
	auto local_entry_map = GetLocalEntryMap(catalog_type);
	if (!local_entry_map) {
		throw InternalException("Catalog type not supported for transaction local storage");
	}
	auto &local_entries = (*local_entry_map)[schema_id];
	if (!local_entries) {
		local_entries = make_uniq<DuckLakeCatalogSet>();
	}
	return *local_entries;
}

optional_ptr<DuckLakeCatalogSet> DuckLakeTransaction::GetTransactionLocalSchemas() {
	return state->new_schemas;
}

optional_ptr<CatalogEntry>
DuckLakeTransaction::GetTransactionLocalSchema(optional_ptr<const DuckLakeSchemaEntry> parent, const Identifier &name) {
	if (!state->new_schemas) {
		return nullptr;
	}
	return state->new_schemas->GetEntry(DuckLakeSchemaEntry::ChildPathKey(parent, name));
}

vector<reference<DuckLakeSchemaEntry>>
DuckLakeTransaction::GetTransactionLocalChildSchemas(const DuckLakeSchemaEntry &parent) {
	vector<reference<DuckLakeSchemaEntry>> result;
	if (!state->new_schemas) {
		return result;
	}
	for (auto &entry : state->new_schemas->GetEntries()) {
		auto &schema = entry.second->Cast<DuckLakeSchemaEntry>();
		auto schema_parent = schema.ParentDuckLakeSchema();
		if (schema_parent && schema_parent->GetSchemaId() == parent.GetSchemaId()) {
			result.push_back(schema);
		}
	}
	return result;
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetTransactionLocalEntry(CatalogType catalog_type,
                                                                         SchemaIndex schema_id,
                                                                         const Identifier &entry_name) {
	auto set = GetTransactionLocalEntries(catalog_type, schema_id);
	if (!set) {
		return nullptr;
	}
	return set->GetEntry(entry_name);
}

optional_ptr<DuckLakeCatalogSet> DuckLakeTransaction::GetTransactionLocalEntries(CatalogType catalog_type,
                                                                                 SchemaIndex schema_id) {
	auto local_entry_map = GetLocalEntryMap(catalog_type);
	if (!local_entry_map) {
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
	auto entry = local_entry_map->find(schema_id);
	if (entry == local_entry_map->end()) {
		return nullptr;
	}
	return entry->second;
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetLocalEntryById(SchemaIndex schema_id) {
	if (!state->new_schemas) {
		return nullptr;
	}
	return state->new_schemas->GetEntryById(schema_id);
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetLatestEntryById(TableIndex table_id) {
	auto local_entry = GetLocalEntryById(table_id);
	if (local_entry) {
		return local_entry;
	}
	return ducklake_catalog.GetEntryById(*this, GetSnapshot(), table_id);
}

optional_ptr<CatalogEntry> DuckLakeTransaction::GetLocalEntryById(TableIndex table_id) {
	for (auto &schema_entry : state->new_tables) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			if (entry.second->type != CatalogType::TABLE_ENTRY) {
				continue;
			}
			if (entry.second->Cast<DuckLakeTableEntry>().GetTableId() == table_id) {
				return entry.second.get();
			}
		}
	}
	return nullptr;
}

MappingIndex DuckLakeTransaction::AddNameMap(unique_ptr<DuckLakeNameMap> name_map) {
	// check if we can re-use a previously added name map
	auto map_index = ducklake_catalog.TryGetCompatibleNameMap(*this, *name_map);
	if (map_index.IsValid()) {
		return map_index;
	}
	lock_guard<mutex> guard(name_map_lock);
	map_index = new_name_maps.TryGetCompatibleNameMap(*name_map);
	if (map_index.IsValid()) {
		// found a compatible map already - return it
		return map_index;
	}
	// no compatible map found - generate a new index
	MappingIndex new_index(GetLocalCatalogId());
	name_map->id = new_index;
	new_name_maps.Add(std::move(name_map));
	return new_index;
}

shared_ptr<const DuckLakeNameMap> DuckLakeTransaction::GetMappingById(MappingIndex mapping_id) {
	{
		// search the transaction-local name maps
		lock_guard<mutex> guard(name_map_lock);
		auto entry = new_name_maps.name_maps.find(mapping_id);
		if (entry != new_name_maps.name_maps.end()) {
			return entry->second;
		}
	}
	// search the catalog name maps
	auto name_map = ducklake_catalog.TryGetMappingById(*this, mapping_id);
	if (name_map) {
		return name_map;
	}
	throw InvalidInputException("Unknown name map id %d when trying to map file", mapping_id.index);
}

string DuckLakeTransaction::GenerateUUIDv7() {
	return UUID::ToString(UUIDv7::GenerateRandomUUID());
}

string DuckLakeTransaction::GenerateUUID() const {
	return GenerateUUIDv7();
}

DuckLakeViewEntry &DuckLakeTransaction::GetTransactionView(DuckLakeViewEntry &view) {
	if (catalog_version == 0 || view.IsTransactionLocal()) {
		return view;
	}
	lock_guard<mutex> guard(transaction_views_lock);
	if (transaction_views_version != catalog_version) {
		// a later schema change can change the binding again
		for (auto &entry : transaction_views) {
			outdated_transaction_views.push_back(std::move(entry.second));
		}
		transaction_views.clear();
		transaction_views_version = catalog_version;
	}
	auto &copy = transaction_views[&view];
	if (!copy) {
		copy = view.CopyUnbound();
	}
	return *copy;
}

idx_t DuckLakeTransaction::GetCatalogVersion() {
	if (catalog_version > 0) {
		return catalog_version;
	}
	// a statement that was prepared in an earlier transaction runs with the entries of this set
	return ducklake_catalog.GetSchemaCatalogVersion(*this, GetSnapshot());
}

} // namespace duckdb
