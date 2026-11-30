#include "storage/ducklake_server_side_commit.hpp"

#include "common/ducklake_row_helpers.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_types.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

template <class CONTAINER>
static string JoinIds(const CONTAINER &ids) {
	return StringUtil::Join(ids, ",", [](const idx_t &id) { return to_string(id); });
}

template <class MAP, class KEY, class T>
static void TakeIfPresent(MAP &entries, const KEY &key, T &target) {
	auto entry = entries.find(key);
	if (entry != entries.end()) {
		target = std::move(entry->second);
	}
}

static DuckLakeColumnStats ReadColumnStatsRow(const QueryResultRow &row, idx_t base, const LogicalType &type,
                                              bool has_exactness) {
	DuckLakeColumnStats s(type);
	if (!row.IsNull(base + 0)) {
		s.column_size_bytes = AsIdx(row, base + 0);
	}
	s.has_num_values = OptBoolFalse(row, base + 1);
	if (s.has_num_values && !row.IsNull(base + 2)) {
		s.num_values = AsIdx(row, base + 2);
	}
	s.has_null_count = OptBoolFalse(row, base + 3);
	if (s.has_null_count && !row.IsNull(base + 4)) {
		s.null_count = AsIdx(row, base + 4);
	}
	if (OptBoolFalse(row, base + 5) && !row.IsNull(base + 6)) {
		s.has_min = true;
		s.min = row.GetValue<string>(base + 6);
	}
	if (OptBoolFalse(row, base + 7) && !row.IsNull(base + 8)) {
		s.has_max = true;
		s.max = row.GetValue<string>(base + 8);
	}
	s.has_contains_nan = OptBoolFalse(row, base + 9);
	if (s.has_contains_nan && !row.IsNull(base + 10)) {
		s.contains_nan = row.GetValue<bool>(base + 10);
	}
	if (!row.IsNull(base + 11)) {
		s.any_valid = row.GetValue<bool>(base + 11);
	}
	if (!row.IsNull(base + 12) && s.extra_stats) {
		s.extra_stats->Deserialize(row.GetValue<string>(base + 12));
	}
	if (has_exactness) {
		s.min_is_exact = OptBoolFalse(row, base + 13);
		s.max_is_exact = OptBoolFalse(row, base + 14);
	}
	return s;
}

//! Read the 9 shared DuckLakeDeleteFile fields starting at `base` column.
//! Layout: file_name, format, delete_count, file_size_bytes, footer_size,
//! encryption_key, begin_snapshot, max_snapshot, source.
static void FillDeleteFileCommon(DuckLakeDeleteFile &f, const QueryResultRow &row, idx_t base) {
	f.file_name = row.GetValue<string>(base + 0);
	f.format = DeleteFileFormatFromString(row.GetValue<string>(base + 1));
	f.delete_count = AsIdx(row, base + 2);
	f.file_size_bytes = AsIdx(row, base + 3);
	f.footer_size = AsIdx(row, base + 4);
	ReadEncryptionKey(row, base + 5, f.encryption_key);
	f.begin_snapshot = OptIdx(row, base + 6);
	f.max_snapshot = OptIdx(row, base + 7);
	f.source = DuckLakeStagedTable::DeleteFileSourceFromString(row.GetValue<string>(base + 8));
}

DuckLakeServerSideCommit::DuckLakeServerSideCommit(ClientContext &context_p, Identifier metadata_schema_name_p,
                                                   int64_t schema_version_p)
    : context(context_p), metadata_schema_name(std::move(metadata_schema_name_p)),
      schema_id(SQLQuotedIdentifier::ToString(metadata_schema_name)), schema_version(schema_version_p),
      fresh_conn(*context_p.db) {
}

void DuckLakeServerSideCommit::SetRetryConfigOverride(const DuckLakeRetryConfig &retry_config_p) {
	retry_config = retry_config_p;
}

void DuckLakeServerSideCommit::SetFilesOwnedByClient(bool files_owned_by_client_p) {
	files_owned_by_client = files_owned_by_client_p;
}

DuckLakeServerSideCommitResult DuckLakeServerSideCommit::Run() {
	auto catalog_version = ReadCatalogVersion();
	supports_v1_1_metadata = catalog_version >= DuckLakeVersion::V1_1;
	supports_v2_0_metadata = catalog_version >= DuckLakeVersion::V2_0_DEV1;
	supports_file_visibility_events = catalog_version >= DuckLakeVersion::V2_0_DEV1;
	supports_row_visibility = catalog_version >= DuckLakeVersion::V2_0_DEV1;
	branch_keyed_lookups = BranchKeyedLookups();
	ReadCommitHeader();
	ReadColumnTypes();
	ReadStagedDeleteFiles();
	ReadStagedDataFiles();
	ReadStagedInlinedData();
	ReadStagedInlinedDeletes();
	ReadStagedInlinedFileDeletes();
	ReadStagedDroppedFiles();
	ReadStagedFlushedInlinedTables();
	ReadStagedCompactions();
	ReadStagedNameMaps();

	// Derive transaction_changes from local_changes the same way DuckLakeTransaction does.
	for (auto &entry : state->local_changes.Changes()) {
		DuckLakeTransaction::AddTableChanges(entry.first, entry.second, transaction_changes);
	}
	// Mirror whole-file drops into the conflict-detection set.
	transaction_changes.tables_deleted_from.insert(state->tables_deleted_from.begin(),
	                                               state->tables_deleted_from.end());
	transaction_changes.tables_delete_attempted.insert(state->tables_delete_attempted.begin(),
	                                                   state->tables_delete_attempted.end());
	commit_tables = transaction_changes.GetChangedTables();

	idx_t committed_snapshot_id = 0;
	idx_t committed_schema_version = static_cast<idx_t>(schema_version);
	// Run the whole commit batch (snapshot + data/stats + changes) in one transaction
	fresh_conn.BeginTransaction();
	state->Commit(transaction_snapshot, transaction_changes, retry_config,
	              BuildContext(committed_snapshot_id, committed_schema_version));

	DuckLakeServerSideCommitResult result;
	result.committed_snapshot_id = static_cast<int64_t>(committed_snapshot_id);
	result.committed_schema_version = static_cast<int64_t>(committed_schema_version);
	result.had_flushes = !state->flushed_inlined_tables.empty();
	return result;
}

void DuckLakeServerSideCommit::ReadCommitHeader() {
	auto result = ScanStagedTable(DuckLakeStagedTableType::COMMIT_HEADER);
	auto header = result->begin();
	if (header == result->end()) {
		throw IOException("Server-side ducklake_commit: no staged commit header");
	}
	auto &row = *header;

	string data_path;
	string separator;
	if (!row.IsNull(4)) {
		data_path = row.GetValue<string>(4);
	}
	if (!row.IsNull(5)) {
		separator = row.GetValue<string>(5);
	}
	state = make_uniq<DuckLakeTransactionState>(*context.db, /*require_commit_message=*/false, new_name_maps,
	                                            std::move(data_path), std::move(separator));
	state->files_owned_by_client = files_owned_by_client;
	state->commit_info.author = row.GetBaseValue(0);
	state->commit_info.commit_message = row.GetBaseValue(1);
	state->commit_info.commit_extra_info = row.GetBaseValue(2);

	if (row.IsNull(3)) {
		transaction_snapshot = ReadLatestSnapshot();
	} else {
		transaction_snapshot.snapshot_id = AsIdx(row, 3);
		transaction_snapshot.next_catalog_id = row.GetValue<uint64_t>(6);
		transaction_snapshot.next_file_id = row.GetValue<uint64_t>(7);
	}
	if (schema_version < 0) {
		transaction_snapshot.schema_version =
		    transaction_snapshot.snapshot_id != DConstants::INVALID_INDEX ? transaction_snapshot.schema_version : 0;
	} else {
		transaction_snapshot.schema_version = static_cast<idx_t>(schema_version);
	}
	attempt_snapshot = transaction_snapshot;
}

void DuckLakeServerSideCommit::ReadStagedDroppedFileEntries() {
	if (staged_dropped_files_read) {
		return;
	}
	vector<idx_t> dropped_file_ids;
	auto dropped_files = ScanStagedTable(DuckLakeStagedTableType::DROPPED_FILE);
	for (auto &row : *dropped_files) {
		auto file_id = AsIdx(row, 1);
		staged_dropped_files.emplace_back(row.GetValue<string>(0), file_id);
		dropped_file_ids.push_back(file_id);
	}
	if (!dropped_file_ids.empty()) {
		auto dropped_stats = RunQuery(
		    StringUtil::Format(
		        "SELECT table_id, record_count, file_size_bytes FROM %s.ducklake_data_file WHERE data_file_id IN (%s)",
		        schema_id, JoinIds(dropped_file_ids)),
		    "read dropped file stats");
		for (auto &row : *dropped_stats) {
			auto &stats = staged_dropped_file_stats[TableIndex(AsIdx(row, 0))];
			stats.row_count += AsIdx(row, 1);
			stats.file_size_bytes += AsIdx(row, 2);
		}
	}
	staged_dropped_files_read = true;
}

void DuckLakeServerSideCommit::ReadColumnTypes() {
	unordered_set<idx_t> table_ids;
	auto data_files = ScanStagedTable(DuckLakeStagedTableType::DATA_FILE);
	for (auto &row : *data_files) {
		table_ids.insert(AsIdx(row, 1));
	}
	auto inlined = ScanStagedTable(DuckLakeStagedTableType::INLINED_DATA);
	for (auto &row : *inlined) {
		table_ids.insert(AsIdx(row, 0));
	}
	ReadStagedDroppedFileEntries();
	for (auto &entry : staged_dropped_file_stats) {
		table_ids.insert(entry.first.index);
	}
	if (table_ids.empty()) {
		return;
	}
	// the server commits on main, so the live columns are those of main at the transaction snapshot
	string live = "col.end_snapshot IS NULL";
	if (supports_row_visibility) {
		live =
		    DuckLakeMetadataManager::RowVisibility("col", DuckLakeMetadataManager::RowKind("column"), "{SNAPSHOT_ID}");
	}
	auto query = SubstitutePlaceholders(StringUtil::Format("SELECT col.table_id, col.column_id, col.column_type "
	                                                       "FROM {METADATA_CATALOG}.ducklake_column col "
	                                                       "WHERE %s AND col.table_id IN (%s)",
	                                                       live, JoinIds(table_ids)),
	                                    transaction_snapshot);
	auto result = RunQuery(query, "read column types");
	for (auto &row : *result) {
		column_types.emplace(make_pair(TableIndex(AsIdx(row, 0)), FieldIndex(AsIdx(row, 1))),
		                     DuckLakeTypes::FromString(row.GetValue<string>(2)));
	}
}

void DuckLakeServerSideCommit::ReadStagedDataFiles() {
	// Per-file column stats keyed by local file id.
	map<DataFileIndex, map<FieldIndex, DuckLakeColumnStats>> per_file_stats;
	{
		auto stats_result = ScanStagedTable(DuckLakeStagedTableType::DATA_FILE_COLUMN_STATS);
		// staged tables from older clients lack the min_is_exact/max_is_exact columns
		bool has_exactness = DuckLakeMetadataManager::ResultHasColumn(*stats_result, "min_is_exact");
		for (auto &row : *stats_result) {
			DataFileIndex local_file_id(AsIdx(row, 0));
			FieldIndex column_id(AsIdx(row, 2));
			auto type_it = column_types.find({TableIndex(AsIdx(row, 1)), column_id});
			if (type_it == column_types.end()) {
				continue;
			}
			auto stats = ReadColumnStatsRow(row, 3, type_it->second, has_exactness);
			per_file_stats[local_file_id].emplace(column_id, std::move(stats));
		}
	}

	// Partition values per local file id.
	map<idx_t, vector<DuckLakeFilePartition>> partition_values_by_file;
	{
		auto part_result = ScanStagedTable(DuckLakeStagedTableType::DATA_FILE_PARTITION);
		for (auto &row : *part_result) {
			DuckLakeFilePartition entry;
			entry.partition_column_idx = AsIdx(row, 1);
			entry.partition_value = row.IsNull(2) ? Value() : Value(row.GetValue<string>(2));
			partition_values_by_file[AsIdx(row, 0)].push_back(std::move(entry));
		}
	}

	map<TableIndex, vector<DuckLakeDataFile>> files_per_table;
	auto files_result = ScanStagedTable(DuckLakeStagedTableType::DATA_FILE);
	bool has_created_by_ducklake = DuckLakeMetadataManager::ResultHasColumn(*files_result, "created_by_ducklake");
	for (auto &row : *files_result) {
		DataFileIndex local_file_id(AsIdx(row, 0));
		DuckLakeDataFile f;
		f.file_name = row.GetValue<string>(3);
		f.row_count = AsIdx(row, 6);
		f.file_size_bytes = AsIdx(row, 7);
		f.footer_size = OptIdx(row, 8);
		f.flush_row_id_start = OptIdx(row, 9);
		f.partition_id = OptIdx(row, 10);
		ReadEncryptionKey(row, 11, f.encryption_key);
		if (!row.IsNull(12)) {
			f.mapping_id = MappingIndex(row.GetValue<uint64_t>(12));
		}
		f.max_partial_file_snapshot = OptIdx(row, 13);
		f.begin_snapshot = OptIdx(row, 14);
		f.row_group_count = OptIdx(row, 16);
		// staged tables from older clients lack the column, and only an added file has a name map
		f.created_by_ducklake = has_created_by_ducklake ? row.GetValue<bool>(17) : !f.mapping_id.IsValid();
		TakeIfPresent(per_file_stats, local_file_id, f.column_stats);
		TakeIfPresent(attached_deletes, local_file_id.index, f.delete_files);
		TakeIfPresent(partition_values_by_file, local_file_id.index, f.partition_values);
		if (!row.IsNull(15)) {
			// row 15 = compaction_id, row 2 = file_order (preserves output order)
			compaction_output_files[AsIdx(row, 15)][AsIdx(row, 2)] = std::move(f);
			continue;
		}
		files_per_table[TableIndex(AsIdx(row, 1))].push_back(std::move(f));
	}

	for (auto &entry : files_per_table) {
		state->local_changes.AppendFiles(entry.first, std::move(entry.second));
	}
}

void DuckLakeServerSideCommit::ReadStagedInlinedData() {
	map<TableIndex, bool> has_preserved_row_ids;

	auto meta_result = ScanStagedTable(DuckLakeStagedTableType::INLINED_DATA);
	for (auto &row : *meta_result) {
		has_preserved_row_ids[TableIndex(AsIdx(row, 0))] = row.GetValue<bool>(1);
	}
	if (has_preserved_row_ids.empty()) {
		return;
	}

	auto rows_result = ScanStagedTable(DuckLakeStagedTableType::INLINED_ROW);
	for (auto &row : *rows_result) {
		TableIndex table_id(AsIdx(row, 0));
		auto pt_it = has_preserved_row_ids.find(table_id);
		if (pt_it == has_preserved_row_ids.end()) {
			continue;
		}
		staged_inlined_tuples[table_id].push_back(row.GetValue<string>(3));
		if (pt_it->second) {
			int64_t rid = row.IsNull(2) ? static_cast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START)
			                            : row.GetValue<int64_t>(2);
			staged_inlined_row_ids[table_id].push_back(rid);
		}
	}

	auto stats_result = ScanStagedTable(DuckLakeStagedTableType::INLINED_COLUMN_STATS);
	// staged tables from older clients lack the min_is_exact/max_is_exact columns
	bool has_exactness = DuckLakeMetadataManager::ResultHasColumn(*stats_result, "min_is_exact");
	map<TableIndex, map<FieldIndex, DuckLakeColumnStats>> stats_per_table;
	for (auto &row : *stats_result) {
		TableIndex table_id(AsIdx(row, 0));
		FieldIndex column_id(AsIdx(row, 1));
		auto type_it = column_types.find({table_id, column_id});
		if (type_it == column_types.end()) {
			continue;
		}
		stats_per_table[table_id].emplace(column_id, ReadColumnStatsRow(row, 2, type_it->second, has_exactness));
	}

	// Build a DuckLakeInlinedData per table, data is null because tuples are spliced as SQL text.
	for (auto &entry : has_preserved_row_ids) {
		auto table_id = entry.first;
		auto tuples_it = staged_inlined_tuples.find(table_id);
		idx_t row_count = (tuples_it == staged_inlined_tuples.end()) ? 0 : tuples_it->second.size();

		auto inlined = make_uniq<DuckLakeInlinedData>();
		inlined->external_row_count = row_count;
		TakeIfPresent(stats_per_table, table_id, inlined->column_stats);
		if (entry.second) {
			auto row_ids_it = staged_inlined_row_ids.find(table_id);
			if (row_ids_it != staged_inlined_row_ids.end()) {
				inlined->row_ids = row_ids_it->second;
			}
		}
		state->local_changes.AppendInlinedData(context, table_id, std::move(inlined));
	}
}

void DuckLakeServerSideCommit::ReadStagedInlinedDeletes() {
	auto result = ScanStagedTable(DuckLakeStagedTableType::INLINED_DELETE);

	map<pair<TableIndex, Identifier>, set<idx_t>> grouped;
	for (auto &row : *result) {
		grouped[{TableIndex(AsIdx(row, 0)), row.GetValue<Identifier>(1)}].insert(AsIdx(row, 2));
	}
	for (auto &entry : grouped) {
		auto &key = entry.first;
		state->local_changes.AddNewInlinedDeletes(key.first, key.second, std::move(entry.second));
	}
}

void DuckLakeServerSideCommit::ReadStagedInlinedFileDeletes() {
	auto result = ScanStagedTable(DuckLakeStagedTableType::INLINED_FILE_DELETE);
	map<pair<TableIndex, idx_t>, set<idx_t>> grouped;
	for (auto &row : *result) {
		grouped[{TableIndex(AsIdx(row, 0)), AsIdx(row, 1)}].insert(AsIdx(row, 2));
	}
	for (auto &entry : grouped) {
		auto &key = entry.first;
		state->local_changes.AddNewInlinedFileDeletes(key.first, key.second, std::move(entry.second));
	}
}

void DuckLakeServerSideCommit::ReadStagedDeleteFiles() {
	auto result = ScanStagedTable(DuckLakeStagedTableType::DELETE_FILE);

	map<pair<TableIndex, string>, vector<DuckLakeDeleteFile>> grouped;
	for (auto &row : *result) {
		if (!row.IsNull(15)) {
			DuckLakeDeleteFile f;
			FillDeleteFileCommon(f, row, /*base=*/3);
			f.row_group_count = OptIdx(row, 16);
			attached_deletes[AsIdx(row, 15)].push_back(std::move(f));
			continue;
		}
		pair<TableIndex, string> key(TableIndex(AsIdx(row, 0)), row.GetValue<string>(1));
		DuckLakeDeleteFile f;
		f.data_file_id = DataFileIndex(AsIdx(row, 2));
		f.data_file_path = key.second;
		FillDeleteFileCommon(f, row, /*base=*/3);
		f.row_group_count = OptIdx(row, 16);
		f.overwrites_existing_delete = OptBoolFalse(row, 12);
		if (!row.IsNull(13)) {
			f.overwritten_delete_file.delete_file_id = DataFileIndex(AsIdx(row, 13));
		}
		if (!row.IsNull(14)) {
			f.overwritten_delete_file.path = row.GetValue<string>(14);
		}
		grouped[key].push_back(std::move(f));
	}
	for (auto &entry : grouped) {
		auto &key = entry.first;
		state->local_changes.AppendDeleteFiles(key.first, key.second, std::move(entry.second));
	}
}

void DuckLakeServerSideCommit::ReadStagedDroppedFiles() {
	ReadStagedDroppedFileEntries();
	for (auto &entry : staged_dropped_files) {
		auto file_id = entry.second;
		state->dropped_files.emplace(entry.first, DataFileIndex(file_id));
	}
	state->dropped_file_stats = staged_dropped_file_stats;
	auto tables = ScanStagedTable(DuckLakeStagedTableType::TABLES_DELETED_FROM);
	for (auto &row : *tables) {
		state->tables_deleted_from.insert(TableIndex(AsIdx(row, 0)));
	}
	auto delete_attempted = ScanStagedTable(DuckLakeStagedTableType::TABLES_DELETE_ATTEMPTED);
	for (auto &row : *delete_attempted) {
		state->tables_delete_attempted.insert(TableIndex(AsIdx(row, 0)));
	}
}

void DuckLakeServerSideCommit::ReadStagedFlushedInlinedTables() {
	auto result = ScanStagedTable(DuckLakeStagedTableType::FLUSHED_INLINED);
	for (auto &row : *result) {
		FlushedInlinedTableInfo entry;
		entry.inlined_table.table_name = row.GetValue<Identifier>(0);
		entry.inlined_table.schema_version = AsIdx(row, 1);
		entry.flush_snapshot_id = AsIdx(row, 2);
		state->flushed_inlined_tables.push_back(std::move(entry));
	}
}

void DuckLakeServerSideCommit::ReadStagedCompactions() {
	struct CompactionShell {
		TableIndex table_id;
		CompactionType type;
		optional_idx row_id_start;
	};
	map<idx_t, CompactionShell> shells;
	auto header_result = ScanStagedTable(DuckLakeStagedTableType::COMPACTION);
	for (auto &row : *header_result) {
		CompactionShell shell;
		shell.table_id = TableIndex(AsIdx(row, 1));
		shell.type = CompactionTypeFromString(row.GetValue<string>(2));
		shell.row_id_start = OptIdx(row, 3);
		shells.emplace(AsIdx(row, 0), std::move(shell));
	}

	map<idx_t, vector<DuckLakeCompactionFileEntry>> sources_by_compaction;
	auto sources_result = ScanStagedTable(DuckLakeStagedTableType::COMPACTION_SOURCE);
	for (auto &row : *sources_result) {
		DuckLakeCompactionFileEntry entry;
		entry.file.id = DataFileIndex(AsIdx(row, 2));
		entry.file.data.path = row.GetValue<string>(3);
		entry.file.row_count = AsIdx(row, 4);
		entry.file.begin_snapshot = AsIdx(row, 5);
		entry.max_partial_file_snapshot = OptIdx(row, 6);
		auto inlined_count = AsIdx(row, 7);
		for (idx_t i = 0; i < inlined_count; i++) {
			entry.inlined_file_deletions.insert(i);
		}
		entry.has_inlined_deletions = inlined_count > 0;
		if (!row.IsNull(8)) {
			DuckLakeCompactionDeleteFileData del;
			del.delete_file_id = DataFileIndex(AsIdx(row, 8));
			if (!row.IsNull(9)) {
				del.data.path = row.GetValue<string>(9);
			}
			del.row_count = AsIdx(row, 10);
			del.end_snapshot = OptIdx(row, 11);
			entry.delete_files.push_back(std::move(del));
		}
		sources_by_compaction[AsIdx(row, 0)].push_back(std::move(entry));
	}

	for (auto &kv : shells) {
		auto &shell = kv.second;
		DuckLakeCompactionEntry entry;
		entry.type = shell.type;
		entry.row_id_start = shell.row_id_start;
		auto it = compaction_output_files.find(kv.first);
		if (it != compaction_output_files.end()) {
			for (auto &output : it->second) {
				entry.written_files.push_back(std::move(output.second));
			}
		}
		TakeIfPresent(sources_by_compaction, kv.first, entry.source_files);
		state->local_changes.AddCompaction(shell.table_id, std::move(entry));
	}
}

void DuckLakeServerSideCommit::ReadStagedNameMaps() {
	map<idx_t, vector<DuckLakeNameMapColumnInfo>> columns_by_map;
	auto entry_result = ScanStagedTable(DuckLakeStagedTableType::NAME_MAP_ENTRY);
	for (auto &row : *entry_result) {
		DuckLakeNameMapColumnInfo column;
		column.column_id = AsIdx(row, 1);
		column.parent_column = OptIdx(row, 2);
		column.source_name = row.GetValue<string>(3);
		column.target_field_id = FieldIndex(AsIdx(row, 4));
		column.hive_partition = OptBoolFalse(row, 5);
		columns_by_map[row.GetValue<uint64_t>(0)].push_back(std::move(column));
	}

	auto header_result = ScanStagedTable(DuckLakeStagedTableType::NAME_MAP);
	for (auto &row : *header_result) {
		DuckLakeColumnMappingInfo mapping;
		mapping.mapping_id = MappingIndex(row.GetValue<uint64_t>(0));
		mapping.table_id = TableIndex(AsIdx(row, 1));
		mapping.map_type = "map_by_name";
		TakeIfPresent(columns_by_map, mapping.mapping_id.index, mapping.map_columns);
		new_name_maps.Add(DuckLakeNameMap::FromColumnMapping(std::move(mapping)));
	}
}

unique_ptr<DuckLakeTableStats> DuckLakeServerSideCommit::BuildTableStats(const DuckLakeGlobalStatsInfo &gs) {
	return DuckLakeTableStats::FromGlobalStats(gs, [&](FieldIndex column_id) -> optional_ptr<const LogicalType> {
		auto type_it = column_types.find({gs.table_id, column_id});
		return type_it == column_types.end() ? nullptr : &type_it->second;
	});
}

shared_ptr<DuckLakeTableStats> DuckLakeServerSideCommit::GetExistingTableStats(TableIndex table_id) {
	auto entry = existing_table_stats.find(table_id);
	if (entry != existing_table_stats.end()) {
		return entry->second;
	}
	// the tables the commit writes are read in one query, not the whole lake
	vector<TableIndex> read_tables;
	for (auto &commit_table : commit_tables) {
		if (!existing_table_stats.count(commit_table) && commit_table != table_id) {
			read_tables.push_back(commit_table);
		}
	}
	read_tables.push_back(table_id);
	string sql =
	    StringUtil::Replace(DuckLakeMetadataManager::GlobalTableStatsQuery(supports_v1_1_metadata, read_tables),
	                        "{METADATA_CATALOG}", schema_id);
	auto result = RunQuery(sql, "read existing table stats");
	auto global_stats = DuckLakeMetadataManager::ParseGlobalTableStats(*result);
	DuckLakeMetadataManager::FillMissingTableSizes(
	    global_stats,
	    [&](string query) {
		    return RunQuery(StringUtil::Replace(query, "{METADATA_CATALOG}", schema_id), "read missing table sizes");
	    },
	    supports_file_visibility_events);
	for (auto &read_table : read_tables) {
		existing_table_stats[read_table] = nullptr;
	}
	for (auto &gs : global_stats) {
		existing_table_stats[gs.table_id] = BuildTableStats(gs);
	}
	return existing_table_stats[table_id];
}

DuckLakeVersion DuckLakeServerSideCommit::ReadCatalogVersion() {
	string sql = StringUtil::Replace("SELECT value FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = 'version'",
	                                 "{METADATA_CATALOG}", schema_id);
	auto result = RunQuery(sql, "read catalog version");
	for (auto &row : *result) {
		return DuckLakeVersionFromString(row.GetValue<string>(0));
	}
	return DuckLakeVersion::V1_0;
}

bool DuckLakeServerSideCommit::BranchKeyedLookups() const {
	// the statements run on the server's own connection, so the engine of its metadata database decides
	auto &database_manager = DatabaseManager::Get(*fresh_conn.context);
	auto database = database_manager.GetDatabase(DatabaseManager::GetDefaultDatabase(*fresh_conn.context));
	auto catalog_type = database ? database->GetCatalog().GetCatalogType() : string();
	return supports_v2_0_metadata && !DuckLakeMetadataManager::IsDuckDBMetadataType(catalog_type);
}

DuckLakeSnapshot DuckLakeServerSideCommit::ReadLatestSnapshot() {
	string sql = StringUtil::Replace(DuckLakeMetadataManager::LatestSnapshotQuery(branch_keyed_lookups, false),
	                                 "{METADATA_CATALOG}", schema_id);
	auto result = RunQuery(sql, "read latest snapshot");
	auto snapshot = DuckLakeMetadataManager::ParseSnapshot(*result);
	if (!snapshot) {
		throw IOException("Server-side ducklake_commit: no snapshot found");
	}
	return *snapshot;
}

unique_ptr<DuckLakeStats> DuckLakeServerSideCommit::BuildStatsMap(vector<DuckLakeGlobalStatsInfo> &global_stats) {
	auto result = make_uniq<DuckLakeStats>();
	for (auto &gs : global_stats) {
		result->table_stats.emplace(gs.table_id, BuildTableStats(gs));
	}
	return result;
}

vector<Identifier> DuckLakeServerSideCommit::LookupInlinedTableNames(TableIndex table_id) {
	vector<Identifier> names;
	auto sql = SubstitutePlaceholders(DuckLakeMetadataManager::GetInlinedTableNamesSql(table_id), attempt_snapshot);
	auto result = RunQuery(sql, "lookup inlined table names");
	for (auto &row : *result) {
		auto inlined_table_name = row.GetValue<Identifier>(0);
		if (supports_row_visibility) {
			DuckLakeMetadataManager::VerifyInlinedTableName(inlined_table_name, table_id);
		}
		names.push_back(inlined_table_name);
	}
	return names;
}

const Identifier &DuckLakeServerSideCommit::ResolveInlinedTableName(TableIndex table_id) {
	auto it = inlined_table_name_cache.find(table_id.index);
	if (it != inlined_table_name_cache.end()) {
		return it->second;
	}
	auto lookup = StringUtil::Replace(DuckLakeMetadataManager::LatestInlinedTableQuery(table_id.index),
	                                  "{METADATA_CATALOG}", schema_id) +
	              ";";
	auto result = RunQuery(lookup, "lookup inlined table name");
	Identifier name;
	for (auto &row : *result) {
		name = row.GetValue<Identifier>(0);
		if (supports_row_visibility) {
			DuckLakeMetadataManager::VerifyInlinedTableName(name, table_id);
		}
	}
	return inlined_table_name_cache.emplace(table_id.index, std::move(name)).first->second;
}

string DuckLakeServerSideCommit::BuildInlinedDataInserts(const vector<DuckLakeInlinedDataInfo> &new_data) {
	// Strip the outer parens off staged tuples, then reuse the shared metadata-manager formatter.
	string batch;
	for (auto &entry : new_data) {
		auto tuples_it = staged_inlined_tuples.find(entry.table_id);
		if (tuples_it == staged_inlined_tuples.end() || tuples_it->second.empty()) {
			continue;
		}
		auto &tuples = tuples_it->second;
		auto row_ids_it = staged_inlined_row_ids.find(entry.table_id);
		const bool has_preserved = row_ids_it != staged_inlined_row_ids.end();

		auto &inlined_table_name = ResolveInlinedTableName(entry.table_id);
		if (inlined_table_name.empty()) {
			throw InternalException("Server-side ducklake_commit: no inlined-data table exists for table %llu - this "
			                        "commit should have taken the client-side path",
			                        entry.table_id.index);
		}

		vector<string> cells_per_row;
		cells_per_row.reserve(tuples.size());
		for (auto &tuple : tuples) {
			cells_per_row.push_back(tuple.size() >= 2 ? tuple.substr(1, tuple.size() - 2) : tuple);
		}
		batch += DuckLakeMetadataManager::FormatInlinedDataInsert(inlined_table_name, entry.row_id_start, has_preserved,
		                                                          has_preserved ? &row_ids_it->second : nullptr,
		                                                          cells_per_row, supports_row_visibility);
	}
	return batch;
}

DuckLakeCommitContext DuckLakeServerSideCommit::BuildContext(idx_t &committed_snapshot_id,
                                                             idx_t &committed_schema_version) {
	DuckLakeCommitContext ctx;
	ctx.commit_info = state->commit_info;
	// a commit that a server passes on starts from the snapshot of its client, which other commits can have followed
	ctx.check_conflicts_first = files_owned_by_client;
	ctx.skip_drop_empty_inlined = true;
	ctx.supports_v1_1_metadata = supports_v1_1_metadata;
	ctx.supports_v2_0_metadata = supports_v2_0_metadata;
	ctx.supports_file_visibility_events = supports_file_visibility_events;
	ctx.supports_row_visibility = supports_row_visibility;
	ctx.branch_keyed_lookups = branch_keyed_lookups;
	ctx.snapshot_and_stats_query =
	    DuckLakeMetadataManager::SnapshotAndStatsAndChangesQuery(supports_v1_1_metadata, branch_keyed_lookups, false);
	ctx.conflict_query_executor = [this](string q) -> unique_ptr<QueryResult> {
		auto sql = SubstitutePlaceholders(std::move(q), transaction_snapshot);
		return fresh_conn.Query(sql);
	};
	ctx.get_snapshot = [this]() {
		return attempt_snapshot;
	};
	ctx.set_attempt_snapshot = [this](DuckLakeSnapshot snapshot) {
		attempt_snapshot = snapshot;
		auto latest_snapshot = ReadLatestSnapshot();
		if (latest_snapshot.snapshot_id != attempt_snapshot.snapshot_id) {
			throw TransactionException("Transaction conflict - concurrent DuckLake commit changed table statistics");
		}
		existing_table_stats.clear();
	};
	ctx.execute_commit_batch = [this](DuckLakeSnapshot snapshot, string &query) -> unique_ptr<QueryResult> {
		query = SubstitutePlaceholders(query, snapshot);
		return fresh_conn.Query(query);
	};
	ctx.commit_connection = [this]() {
		fresh_conn.Commit();
	};
	// the outcome only moves forward: PUBLISHED is final
	ctx.report_commit_outcome = [this](DuckLakeCommitOutcome reported) {
		commit_outcome = MaxValue(commit_outcome, reported);
	};
	ctx.try_rollback = [this]() {
		if (fresh_conn.context->transaction.HasActiveTransaction()) {
			fresh_conn.Rollback();
		}
	};
	ctx.prepare_retry = [this]() {
		fresh_conn.BeginTransaction();
	};
	ctx.query_metadata = [this](string q) -> unique_ptr<QueryResult> {
		// Snapshot-scoped placeholders are absent on this path; empty snapshot is a no-op.
		DuckLakeSnapshot empty {};
		auto sql = SubstitutePlaceholders(std::move(q), empty);
		return fresh_conn.Query(sql);
	};
	ctx.query_metadata_with_snapshot = [this](DuckLakeSnapshot snapshot, string q) -> unique_ptr<QueryResult> {
		auto sql = SubstitutePlaceholders(std::move(q), snapshot);
		return fresh_conn.Query(sql);
	};
	ctx.write_inlined_data = [this](DuckLakeSnapshot &, const vector<DuckLakeInlinedDataInfo> &new_data,
	                                const vector<DuckLakeTableInfo> &, const vector<DuckLakeTableInfo> &) -> string {
		return BuildInlinedDataInserts(new_data);
	};
	ctx.write_inlined_file_deletes = [this](const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes) -> string {
		bool created_new_table = false;
		return DuckLakeMetadataManager::WriteNewInlinedFileDeletesSql(new_deletes, created_new_table,
		                                                              supports_row_visibility);
	};
	ctx.get_table_stats = [this](TableIndex table_id) -> shared_ptr<DuckLakeTableStats> {
		return GetExistingTableStats(table_id);
	};
	ctx.build_stats_map = [this](vector<DuckLakeGlobalStatsInfo> &stats) {
		return BuildStatsMap(stats);
	};
	ctx.get_table_column_schema = [this](TableIndex table_id) {
		vector<DuckLakeColumnSchemaEntry> schema;
		auto sql = SubstitutePlaceholders(
		    DuckLakeMetadataManager::GetTableColumnSchemaSql(table_id, supports_row_visibility), attempt_snapshot);
		auto result = RunQuery(sql, "read table column schema");
		for (auto &row : *result) {
			// parent_column IS NULL => top-level root; otherwise a nested leaf carrying its own leaf type.
			bool is_root = row.IsNull(3);
			schema.push_back({FieldIndex(static_cast<idx_t>(row.GetValue<int64_t>(0))), row.GetValue<Identifier>(1),
			                  DuckLakeTypes::FromString(row.GetValue<string>(2)), is_root});
		}
		return schema;
	};
	ctx.get_inlined_table_names = [this](TableIndex table_id) {
		return LookupInlinedTableNames(table_id);
	};
	ctx.inlined_file_deletion_table_exists = [this](TableIndex table_id) {
		return InlinedFileDeletionTableExists(table_id);
	};
	ctx.get_net_data_file_row_count = [this](TableIndex table_id) -> idx_t {
		Identifier inlined_deletion_table;
		if (InlinedFileDeletionTableExists(table_id)) {
			inlined_deletion_table = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
		}
		auto sql =
		    SubstitutePlaceholders(DuckLakeMetadataManager::GetNetDataFileRowCountSql(
		                               table_id, inlined_deletion_table, supports_file_visibility_events, false, true),
		                           attempt_snapshot);
		auto result = RunQuery(sql, "read net data file row count");
		for (auto &row : *result) {
			return row.GetValue<idx_t>(0);
		}
		// LCOV_EXCL_START
		return 0;
		// LCOV_EXCL_STOP
	};
	ctx.set_catalog_version = [&committed_schema_version](idx_t v) {
		committed_schema_version = v;
	};
	ctx.set_committed_snapshot_id = [&committed_snapshot_id](idx_t v, idx_t, idx_t) {
		committed_snapshot_id = v;
	};
	return ctx;
}

bool DuckLakeServerSideCommit::InlinedFileDeletionTableExists(TableIndex table_id) {
	auto database_name = DatabaseManager::GetDefaultDatabase(*fresh_conn.context);
	auto table_name = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
	return fresh_conn.TableInfo(database_name, metadata_schema_name, table_name) != nullptr;
}

string DuckLakeServerSideCommit::SubstitutePlaceholders(string sql, const DuckLakeSnapshot &snapshot) const {
	sql = DuckLakeUtil::ReplacePlaceholders(
	    sql, {{"{METADATA_CATALOG}", schema_id},
	          {"{METADATA_CATALOG_NAME_LITERAL}", "(SELECT current_database())"},
	          {"{METADATA_SCHEMA_NAME_LITERAL}", SQLString::ToString(metadata_schema_name.GetIdentifierName())}});
	DuckLakeMetadataManager::SubstituteSnapshotPlaceholders(snapshot, sql);
	return sql;
}

unique_ptr<QueryResult> DuckLakeServerSideCommit::RunQuery(const string &query, const char *what) {
	auto result = fresh_conn.Query(query);
	result->ThrowIfError(StringUtil::Format("Server-side ducklake_commit (%s) failed: ", what));
	return result;
}

unique_ptr<QueryResult> DuckLakeServerSideCommit::ScanStagedTable(DuckLakeStagedTableType kind) {
	string table_name = DuckLakeStagedTable::BaseName(kind);
	auto &temp_catalog = Catalog::GetCatalog(context, TEMP_CATALOG);
	auto &table_entry =
	    temp_catalog
	        .GetEntry<TableCatalogEntry>(
	            context, QualifiedName(temp_catalog.GetName(), Identifier(DEFAULT_SCHEMA), Identifier(table_name)))
	        .Cast<DuckTableEntry>();
	auto &storage = table_entry.GetStorage();

	auto types = storage.GetTypes();
	auto &columns = storage.Columns();
	vector<Identifier> names;
	vector<StorageIndex> column_ids;
	for (idx_t i = 0; i < columns.size(); i++) {
		names.push_back(columns[i].Name());
		column_ids.emplace_back(i);
	}

	auto &duck_transaction = DuckTransaction::Get(context, temp_catalog);
	TableScanState scan_state;
	storage.InitializeScan(context, duck_transaction, scan_state, column_ids);

	auto collection = make_uniq<ColumnDataCollection>(context, types);
	DataChunk chunk;
	chunk.Initialize(context, types);
	while (true) {
		chunk.Reset();
		storage.Scan(duck_transaction, chunk, scan_state);
		if (chunk.size() == 0) {
			break;
		}
		collection->Append(chunk);
	}
	StatementProperties properties;
	properties.return_type = StatementReturnType::QUERY_RESULT;
	return make_uniq<QueryResult>(StatementType::SELECT_STATEMENT, properties, std::move(names), std::move(collection),
	                              context.GetClientProperties());
}

} // namespace duckdb
