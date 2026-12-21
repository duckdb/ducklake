#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "common/ducklake_data_file.hpp"
#include "duckdb/common/file_system.hpp"

namespace duckdb {

static unique_ptr<FunctionData> DuckLakeRemoveDataFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                            vector<LogicalType> &return_types,
                                                            vector<Identifier> &names) {
	auto result = make_uniq<DuckLakeDataFilesBindData>(context, input, DatabaseModificationType::DELETE_DATA);
	result->BindPaths(input.inputs[2]);
	names.emplace_back("filename");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(result);
}

static void DuckLakeRemoveDataFilesExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DuckLakeDataFilesBindData>();
	auto &transaction = DuckLakeTransaction::Get(context, bind_data.catalog);
	auto &table = bind_data.table;
	auto table_id = table.GetTableId();

	// the committed files are listed as ducklake_list_files does, the transaction-local files are kept separately
	vector<DuckLakeFileListExtendedEntry> committed_files;
	optional_idx listed_snapshot;
	if (!table.IsTransactionLocal()) {
		auto &metadata_manager = transaction.GetMetadataManager();
		auto snapshot = transaction.GetSnapshot();
		committed_files = metadata_manager.GetExtendedFilesForTable(table, snapshot);
		listed_snapshot = snapshot.snapshot_id;
	}
	transaction.VerifyAttachedBranchRow();
	auto local_files = transaction.GetTransactionLocalFiles(table_id);
	// paths are matched with the separators of the platform, a registered path keeps the separators it was given
	auto &fs = FileSystem::GetFileSystem(context);
	auto normalize = [&](const string &p) {
		return fs.ConvertSeparators(p);
	};
	// the files of each path in list order
	unordered_map<string, vector<idx_t>> committed_by_path;
	for (idx_t file_idx = 0; file_idx < committed_files.size(); file_idx++) {
		committed_by_path[normalize(committed_files[file_idx].file.path)].push_back(file_idx);
	}
	unordered_map<string, idx_t> local_by_path;
	for (idx_t file_idx = 0; file_idx < local_files.size(); file_idx++) {
		local_by_path.emplace(normalize(local_files[file_idx].file_name), file_idx);
	}
	// the local files are listed once, so a path removed by this call is not a data file of the table anymore
	idx_t removed_files = 0;
	set<string> removed_paths;
	for (auto &input_path : bind_data.paths) {
		auto path = normalize(input_path);
		bool found = false;
		bool removed = removed_paths.find(path) != removed_paths.end();
		auto committed_entry = committed_by_path.find(path);
		if (!removed && committed_entry != committed_by_path.end()) {
			for (auto file_idx : committed_entry->second) {
				auto &file = committed_files[file_idx];
				// a committed file dropped earlier in the transaction can be registered again as a local file
				if (transaction.FileIsDropped(file.file_id)) {
					continue;
				}
				// the file keeps serving older snapshots, it is only ended at the commit snapshot
				transaction.DropFile(table_id, file.file_id, file.file.path, file.row_count, file.file.file_size_bytes);
				removed_files++;
				found = true;
				break;
			}
		}
		if (found) {
			continue;
		}
		auto local_entry = local_by_path.find(path);
		if (!removed && local_entry != local_by_path.end()) {
			auto &file = local_files[local_entry->second];
			removed_paths.insert(path);
			auto drop_result = transaction.TryDropTransactionLocalFile(context, table_id, file.file_name);
			if (drop_result == LocalFileDropResult::KEEPS_HISTORY) {
				throw InvalidInputException("Cannot remove file \"%s\" - it holds rows flushed from earlier snapshots",
				                            input_path);
			}
			// another call of the statement can have dropped the file after the local files were listed
			found = drop_result == LocalFileDropResult::DROPPED;
		}
		if (!found) {
			throw InvalidInputException("File \"%s\" is not a data file of table %s - ducklake_list_files lists "
			                            "the data files of a table",
			                            input_path, table.name);
		}
	}
	if (removed_files && removed_files == committed_files.size()) {
		transaction.MarkAllFilesDropped(table_id, listed_snapshot.GetIndex());
	}
}

TableFunctionSet DuckLakeRemoveDataFilesFunction::GetFunctions() {
	return DuckLakeDataFilesBindData::GetFunctions(
	    "ducklake_remove_data_files", DuckLakeRemoveDataFilesExecute, DuckLakeRemoveDataFilesBind,
	    [](TypedKwargs &options) { options.Add("schema", LogicalType::VARCHAR); });
}

} // namespace duckdb
