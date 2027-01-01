#include "functions/ducklake_table_functions.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "common/parquet_file_scanner.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_catalog.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/settings.hpp"
#include "storage/ducklake_geo_stats.hpp"
#include <unordered_set>

namespace duckdb {

//! The paths are the globs of the files to add
struct DuckLakeAddDataFilesData : public DuckLakeDataFilesBindData {
	using DuckLakeDataFilesBindData::DuckLakeDataFilesBindData;

	bool allow_missing = false;
	bool ignore_extra_columns = false;
	bool hive_partitioning = true;
};

static unique_ptr<FunctionData> DuckLakeAddDataFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<DuckLakeAddDataFilesData>(context, input, DatabaseModificationType::INSERT_DATA);
	if (result->catalog.IsEncrypted()) {
		// every data file of an encrypted catalog is read with its own key, which an added file does not have
		throw NotImplementedException("ducklake_add_data_files is not supported for an encrypted DuckLake catalog");
	}
	result->BindPaths(input.inputs[2]);
	result->allow_missing = DuckLakeTableFunctionUtil::GetBooleanOption(input, "allow_missing", false);
	result->ignore_extra_columns = DuckLakeTableFunctionUtil::GetBooleanOption(input, "ignore_extra_columns", false);
	result->hive_partitioning = DuckLakeTableFunctionUtil::GetBooleanOption(input, "hive_partitioning", true);

	names.emplace_back("filename");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(result);
}

struct ParquetColumn {
	idx_t column_id;
	Identifier name;
	//! The name in the Parquet schema, which the mapping can rename
	string parquet_name;
	string converted_type;
	optional_idx field_id;
	string logical_type;
	bool repeated = false;
	//! The type that the Parquet reader reads the column as
	LogicalType duckdb_type;
	//! Set when the field mapping is made - see the skip_stats_columns option
	bool skip_bounds = false;
	//! Set when the field mapping is made if the bounds are in a type that the reader casts to the field type
	LogicalType bounds_type;
	//! The dotted path of the column, set when the field mapping is made
	string path;
	//! A root group that the Parquet reader reads as VARIANT
	bool is_variant = false;
	vector<DuckLakeColumnStats> column_stats;

	vector<unique_ptr<ParquetColumn>> child_columns;
};

struct HivePartition {
	FieldIndex field_index;
	LogicalType field_type;
	Value hive_value;
	DuckLakeTransform transform;
	optional_idx partition_key_index;
};

static bool IsValidTransformedHivePartitionValue(const Value &hive_value,
                                                 const DuckLakePartitionField &partition_field) {
	if (partition_field.transform.type != DuckLakeTransformType::BUCKET) {
		return true;
	}
	if (hive_value.IsNull()) {
		return true;
	}
	auto bucket_value = hive_value.GetValue<int32_t>();
	if (bucket_value < 0) {
		return false;
	}
	return NumericCast<idx_t>(bucket_value) < partition_field.transform.bucket_count;
}

struct ParquetFileMetadata {
	string filepath;
	vector<unique_ptr<ParquetColumn>> columns;
	unordered_map<idx_t, reference<ParquetColumn>> column_id_map;
	optional_idx row_count;
	optional_idx file_size_bytes;
	optional_idx footer_size;
	optional_idx row_group_count;

	// Store the column mapping entries once they are computed
	vector<unique_ptr<DuckLakeNameMapEntry>> map_entries;
	// Map from parquet column to the corresponding field ID and type
	unordered_map<idx_t, pair<FieldIndex, LogicalType>> column_id_to_field_map;
	// Map from field ID to hive partition statistics (for partition columns)
	vector<HivePartition> hive_partition_values;
	// Columns absent from the file and the value they read as
	vector<DuckLakeMissingField> missing_columns;
	// VARIANT root columns, by field index
	vector<pair<FieldIndex, reference<ParquetColumn>>> variant_columns;
};

// The absolute path of a file without "." and "..", in which a symbolic link stays the link
static string GetAbsolutePath(FileSystem &fs, const string &file_path, const string &canonical_path) {
	if (DuckLakeUtil::IsRemotePath(file_path)) {
		return canonical_path;
	}
	auto path = Path::FromString(fs.ConvertSeparators(file_path));
	// on Windows "\name" starts at the root of the current drive
	auto from_root = path.GetBase() == "\\";
	if (from_root || !path.IsAbsolute()) {
		auto working_directory = Path::FromString(FileSystem::GetWorkingDirectory());
		path = (from_root ? Path::FromString(working_directory.GetBase()) : working_directory).Join(path.GetPath());
	}
	auto absolute_path = path.ToString();
	if (DuckLakeUtil::IsSamePath(fs, absolute_path, canonical_path)) {
		return canonical_path;
	}
	// the text misses ".." behind a link, a name with a backslash and "C:name" on another drive
	return fs.CanonicalizePath(absolute_path) == canonical_path ? absolute_path : canonical_path;
}

//! The values that the table reads from the hive keys of a path
struct HivePathValues {
	map<string, Value> values;
	//! Whether the table takes these values
	bool valid = true;

	//! Whether another path gives all of these values as well
	bool ContainedIn(const HivePathValues &other) const {
		return std::all_of(values.begin(), values.end(), [&](const pair<const string, Value> &entry) {
			auto other_value = other.values.find(entry.first);
			return other_value != other.values.end() && Value::NotDistinctFrom(entry.second, other_value->second);
		});
	}
	//! Whether another path gives another value for one of the keys
	bool ConflictsWith(const HivePathValues &other) const {
		return std::any_of(values.begin(), values.end(), [&](const pair<const string, Value> &entry) {
			auto other_value = other.values.find(entry.first);
			return other_value != other.values.end() && !Value::NotDistinctFrom(entry.second, other_value->second);
		});
	}
};

struct DuckLakeFileProcessor {
public:
	DuckLakeFileProcessor(DuckLakeTransaction &transaction, ClientContext &context,
	                      const DuckLakeAddDataFilesData &bind_data)
	    : transaction(transaction), context(context), table(bind_data.table), allow_missing(bind_data.allow_missing),
	      ignore_extra_columns(bind_data.ignore_extra_columns), hive_partitioning(bind_data.hive_partitioning),
	      skipped_fields(bind_data.table.GetSkippedStatsFields()) {
		// the constraint is only enforced for the root columns, like it is for an insert
		auto not_null_fields = table.GetNotNullFields();
		for (auto &field_id : table.GetFieldData().GetFieldIds()) {
			if (not_null_fields.count(field_id->Name())) {
				not_null_columns.emplace(field_id->GetFieldIndex().index, field_id->Name());
			}
		}
		auto partition_data = table.GetPartitionData();
		if (partition_data) {
			partition_key_names = DuckLakePartitionUtils::GetPartitionKeyNames(*partition_data, table.GetFieldData());
			for (idx_t field_idx = 0; field_idx < partition_data->fields.size(); field_idx++) {
				auto &partition_field = partition_data->fields[field_idx];
				auto field_id = table.GetFieldData().GetByFieldIndex(partition_field.field_id);
				auto key_type =
				    DuckLakePartitionUtils::GetPartitionKeyType(partition_field.transform.type, field_id->Type());
				partition_key_types.emplace(partition_key_names[field_idx], std::move(key_type));
				if (partition_field.transform.type == DuckLakeTransformType::IDENTITY) {
					identity_hive_keys.emplace(partition_field.field_id.index, partition_key_names[field_idx]);
					if (not_null_columns.count(partition_field.field_id.index)) {
						not_null_partition_keys.insert(partition_key_names[field_idx]);
					}
				}
			}
		}
	}

	vector<DuckLakeDataFile> AddFiles(const vector<string> &globs);

private:
	void ReadParquetFullMetadata(const string &glob, vector<DuckLakeDataFile> &result);
	void AddFilesFromMetadata(const DataChunk &chunk, vector<DuckLakeDataFile> &result);
	//! The hive key of a column with its name in the file, or its name in the table if the file does not have it
	const string &GetHiveKey(const DuckLakeFieldId &field_id, const string &name) const;
	//! The type of the values of a hive key and whether one can be NULL, if the table reads the key for the file
	optional_ptr<const LogicalType> GetHiveType(const ParquetFileMetadata &file, const string &hive_key,
	                                            bool &allows_null) const;
	HivePathValues GetHiveValues(const ParquetFileMetadata &file, const string &path);
	string GetStoredPath(FileSystem &fs, const ParquetFileMetadata &file, const string &path,
	                     const string &canonical_path, const std::function<bool(const ParquetColumn &)> &can_have_null);
	DuckLakeDataFile AddFileToTable(ParquetFileMetadata &file);
	void CheckNotNullStats(FieldIndex field_index, const DuckLakeColumnStats &stats) const;
	void CheckNotNullValues(const ParquetFileMetadata &file_metadata, const ParquetColumn &column,
	                        FieldIndex field_index) const;
	unique_ptr<DuckLakeNameMapEntry> MapColumn(ParquetFileMetadata &file_metadata, ParquetColumn &column,
	                                           const DuckLakeFieldId &field_id, string prefix, bool repeated);
	vector<unique_ptr<DuckLakeNameMapEntry>> MapColumns(ParquetFileMetadata &file,
	                                                    vector<unique_ptr<ParquetColumn>> &parquet_columns,
	                                                    const vector<unique_ptr<DuckLakeFieldId>> &field_ids,
	                                                    const string &prefix = string(), bool repeated = false,
	                                                    bool nested = false);
	void CollectLiveFieldIds(const vector<unique_ptr<DuckLakeFieldId>> &field_ids, unordered_set<idx_t> &result);
	void ValidateParquetFieldIds(const ParquetFileMetadata &file, const vector<unique_ptr<ParquetColumn>> &columns,
	                             const unordered_set<idx_t> &live_field_ids, const string &prefix = string());
	void MapColumnStats(ParquetFileMetadata &file_metadata, DuckLakeDataFile &result);
	DuckLakeColumnStats ConstantColumnStats(const ParquetFileMetadata &file_metadata, FieldIndex field_index,
	                                        const LogicalType &field_type, const Value &value) const;
	unique_ptr<DuckLakeNameMapEntry> MapHiveColumn(ParquetFileMetadata &file_metadata, const DuckLakeFieldId &field_id,
	                                               const string &hive_key, const Value &hive_value);
	bool TryMapHiveColumn(ParquetFileMetadata &file_metadata, bool nested, const string &name,
	                      const DuckLakeFieldId &field_id, vector<unique_ptr<DuckLakeNameMapEntry>> &column_maps);
	void DetermineMapping(ParquetFileMetadata &file);
	void MapPartitionColumns(ParquetFileMetadata &file);
	void WrapRepeatedColumn(ParquetFileMetadata &file_metadata, ParquetColumn &column);

	void CheckMatchingType(const LogicalType &type, ParquetColumn &column);

private:
	DuckLakeTransaction &transaction;
	ClientContext &context;
	DuckLakeTableEntry &table;
	bool allow_missing;
	bool ignore_extra_columns;
	map<string, string> hive_partitions;
	bool hive_partitioning;
	//! The hive values of the files that were added, by their canonical path
	unordered_map<string, vector<HivePathValues>> processed_files;
	unordered_map<string, string> canonical_directories;
	unordered_set<idx_t> skipped_fields;
	//! The types bound from the DuckDB type strings of the files
	unordered_map<string, LogicalType> bound_types;
	//! The root columns of the table that do not allow NULL values, by field index
	unordered_map<idx_t, Identifier> not_null_columns;
	vector<string> partition_key_names;
	map<string, LogicalType> partition_key_types;
	unordered_set<string> not_null_partition_keys;
	//! The hive keys of the identity partitions by field index
	unordered_map<idx_t, string> identity_hive_keys;
};

static string GetStringOrEmpty(const VectorIterator<string_t>::ValueEntry &entry) {
	return entry.IsValid() ? entry.GetValue().GetString() : string();
}

static optional_idx GetOptionalIndex(const VectorIterator<int64_t>::ValueEntry &entry) {
	return entry.IsValid() ? optional_idx(entry.GetValue()) : optional_idx();
}

// Deprecated statistics use signed comparisons
static bool DeprecatedStatsAreBounds(const string &physical_type, const LogicalType &type) {
	return physical_type != "BYTE_ARRAY" && physical_type != "FIXED_LEN_BYTE_ARRAY" && !type.IsUnsigned();
}

// A bound of the footer is its min_value or max_value when no deprecated value differs from it
static bool IsNewBound(const VectorIterator<string_t>::ValueEntry &bound,
                       const VectorIterator<string_t>::ValueEntry &new_bound) {
	return new_bound.IsValid() && bound.GetValue() == new_bound.GetValue();
}

// The footer shows a string statistic that is no valid UTF-8 as the text of a blob, which bounds no string
static bool IsInvalidString(const LogicalType &type, const string_t &bound) {
	if (type.id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	string error;
	CastParameters parameters(false, &error);
	idx_t size;
	if (!Blob::TryGetBlobSize(bound, size, parameters)) {
		return false;
	}
	auto bytes = make_unsafe_uniq_array_uninitialized<char>(size);
	Blob::ToBlob(bound, data_ptr_cast(bytes.get()));
	return !Value::StringIsValid(bytes.get(), size);
}

// Negative counts signal a parquet reader underflow
static bool TryGetCount(const VectorIterator<int64_t>::ValueEntry &entry, idx_t &result) {
	return entry.IsValid() && TryCast::Operation<int64_t, idx_t>(entry.GetValue(), result);
}

static InvalidInputException MappingError(const string &column_name, const string &file_path,
                                          const DuckLakeTableEntry &table, const string &failures) {
	return InvalidInputException("Failed to map column \"%s\" from file \"%s\" to the column in table %s\n* %s",
	                             column_name, file_path, table.name, failures);
}

void DuckLakeFileProcessor::ReadParquetFullMetadata(const string &glob, vector<DuckLakeDataFile> &written_files) {
	// mapping a file can query the metadata connection, so the stream has its own and never reads the metadata catalog
	auto connection = transaction.NewMetadataConnection();
	CatalogSearchEntry system_entry(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA));
	ClientData::Get(*connection->context).catalog_search_path->Set(system_entry, CatalogSetPathType::SET_DIRECTLY);
	// the stream lasts as long as the mapping, so it takes the time limit of the caller
	auto time_limit = Settings::Get<MaxExecutionTimeSetting>(context);
	Settings::Set<MaxExecutionTimeSetting>(*connection->context, SetScope::SESSION, Value::BIGINT(time_limit));
	// a file that is listed more than once is added by its first path
	Settings::Set<PreserveInsertionOrderSetting>(*connection->context, SetScope::SESSION, Value::BOOLEAN(true));
	auto result = connection->Submit(StringUtil::Format(R"(
SELECT
    list_transform(parquet_file_metadata, lambda x: struct_pack(
        file_name := x.file_name,
        num_rows := x.num_rows,
        file_size_bytes := x.file_size_bytes,
        footer_size := x.footer_size,
        num_row_groups := x.num_row_groups
    )) AS parquet_file_metadata,
    list_transform(parquet_metadata, lambda x: struct_pack(
        column_id := x.column_id,
        stats_min := COALESCE(x.stats_min, x.stats_min_value),
        stats_max := COALESCE(x.stats_max, x.stats_max_value),
        stats_null_count := x.stats_null_count,
		stats_num_values := x.num_values,
        total_compressed_size := x.total_compressed_size,
        geo_bbox := x.geo_bbox,
        geo_types := x.geo_types,
        min_is_exact := x.min_is_exact AND (x.stats_min IS NULL OR x.stats_min = x.stats_min_value),
        max_is_exact := x.max_is_exact AND (x.stats_max IS NULL OR x.stats_max = x.stats_max_value),
        min_value := x.stats_min_value,
        max_value := x.stats_max_value,
        physical_type := x."type"
    )) AS parquet_metadata,
    list_transform(parquet_schema, lambda x: struct_pack(
        "name" := x."name",
        num_children := x.num_children,
        converted_type := x.converted_type,
        field_id := x.field_id,
        logical_type := x.logical_type,
        repetition_type := x.repetition_type,
        duckdb_type := x.duckdb_type
    )) AS parquet_schema
FROM parquet_full_metadata(%s)
)",
	                                                    SQLString(glob)));
	result->ThrowIfError("Failed to add data files to DuckLake: ");
	QueryResultStream<> stream(std::move(result));
	while (auto chunk = stream.Fetch()) {
		context.InterruptCheck();
		AddFilesFromMetadata(*chunk, written_files);
	}
	if (stream.HasError()) {
		stream.GetErrorObject().Throw("Failed to add data files to DuckLake: ");
	}
}

void DuckLakeFileProcessor::AddFilesFromMetadata(const DataChunk &chunk, vector<DuckLakeDataFile> &written_files) {
	using ParquetFileRow = VectorStructType<string_t, int64_t, uint64_t, uint64_t, int64_t>;
	using ParquetBBoxRow = VectorStructType<double, double, double, double, double, double, double, double>;
	using ParquetStatsRow = VectorStructType<int64_t, string_t, string_t, int64_t, int64_t, int64_t, ParquetBBoxRow,
	                                         VectorListType<string_t>, bool, bool, string_t, string_t, string_t>;
	using ParquetSchemaRow = VectorStructType<string_t, int64_t, string_t, int64_t, string_t, string_t, string_t>;
	for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
		auto file_iter = chunk.data[0].Values<VectorListType<ParquetFileRow>>();
		auto stats_iter = chunk.data[1].Values<VectorListType<ParquetStatsRow>>();
		auto schema_iter = chunk.data[2].Values<VectorListType<ParquetSchemaRow>>();
		auto file_entry = file_iter[row_idx].GetChildValue(0);
		auto filepath = file_entry.GetChildValue<0>().GetValue().GetString();

		ParquetFileMetadata file;
		file.row_count = file_entry.GetChildValue<1>().GetValue();
		file.file_size_bytes = file_entry.GetChildValue<2>().GetValue();
		file.footer_size = file_entry.GetChildValue<3>().GetValue();
		file.row_group_count = NumericCast<idx_t>(file_entry.GetChildValue<4>().GetValue());

		bool saw_root = false;
		vector<idx_t> child_counts;
		idx_t next_column_id = 0;
		vector<ParquetColumn *> column_stack;
		for (auto schema_entry : schema_iter[row_idx].GetChildValues()) {
			auto num_children = schema_entry.GetChildValue<1>();
			idx_t child_count = num_children.IsValid() ? num_children.GetValue() : 0;

			if (!saw_root) {
				// parquet_full_metadata emits the synthetic root node as the first entry per file.
				saw_root = true;
				child_counts.push_back(child_count);
				continue;
			}
			if (child_counts.empty()) {
				throw InvalidInputException("child_counts provided by parquet_schema are unaligned");
			}

			auto column = make_uniq<ParquetColumn>();
			column->parquet_name = schema_entry.GetChildValue<0>().GetValue().GetString();
			column->name = Identifier(column->parquet_name);
			column->converted_type = GetStringOrEmpty(schema_entry.GetChildValue<2>());
			column->field_id = GetOptionalIndex(schema_entry.GetChildValue<3>());
			column->logical_type = GetStringOrEmpty(schema_entry.GetChildValue<4>());
			column->repeated = GetStringOrEmpty(schema_entry.GetChildValue<5>()) == "REPEATED";
			auto duckdb_type = GetStringOrEmpty(schema_entry.GetChildValue<6>());
			if (!duckdb_type.empty()) {
				auto entry = bound_types.find(duckdb_type);
				if (entry == bound_types.end()) {
					auto bound_type = DuckLakeTypes::FromDuckDBString(duckdb_type, context);
					entry = bound_types.emplace(duckdb_type, std::move(bound_type)).first;
				}
				column->duckdb_type = entry->second;
			}
			column->is_variant = column_stack.empty() && column->duckdb_type.id() == LogicalTypeId::VARIANT;

			if (child_count == 0) {
				column->column_id = next_column_id++;
			} else {
				column->column_id = DConstants::INVALID_INDEX;
			}

			ParquetColumn *column_ptr = nullptr;
			if (column_stack.empty()) {
				file.columns.push_back(std::move(column));
				column_ptr = file.columns.back().get();
			} else {
				column_stack.back()->child_columns.push_back(std::move(column));
				column_ptr = column_stack.back()->child_columns.back().get();
			}

			if (column_ptr->column_id != DConstants::INVALID_INDEX) {
				file.column_id_map.emplace(column_ptr->column_id, reference<ParquetColumn>(*column_ptr));
			}

			child_counts.back()--;
			if (child_counts.back() == 0) {
				if (!column_stack.empty()) {
					column_stack.pop_back();
				}
				child_counts.pop_back();
			}
			if (child_count > 0) {
				column_stack.push_back(column_ptr);
				child_counts.push_back(child_count);
			}
		}

		auto &fs = FileSystem::GetFileSystem(context);
		auto canonical_filepath = fs.CanonicalizePath(filepath);
		// a footer can leave the number of NULL values open
		auto can_have_null = [&](const ParquetColumn &column) {
			for (auto stats_entry : stats_iter[row_idx].GetChildValues()) {
				auto column_id = stats_entry.GetChildValue<0>();
				idx_t null_count;
				if (column_id.IsValid() && NumericCast<idx_t>(column_id.GetValue()) == column.column_id &&
				    (!TryGetCount(stats_entry.GetChildValue<3>(), null_count) || null_count > 0)) {
					return true;
				}
			}
			return false;
		};
		file.filepath = GetStoredPath(fs, file, filepath, canonical_filepath, can_have_null);
		// overlapping globs and links list a file again, which is only added for another value of a hive key
		auto hive_values = GetHiveValues(file, file.filepath);
		auto &added_files = processed_files[canonical_filepath];
		auto is_added = std::any_of(added_files.begin(), added_files.end(), [&](const HivePathValues &added_values) {
			return !hive_values.ConflictsWith(added_values);
		});
		if (is_added) {
			continue;
		}
		added_files.push_back(std::move(hive_values));

		DetermineMapping(file);

		for (auto stats_entry : stats_iter[row_idx].GetChildValues()) {
			auto column_id_entry = stats_entry.GetChildValue<0>();
			if (!column_id_entry.IsValid()) {
				// LCOV_EXCL_START
				continue;
				// LCOV_EXCL_STOP
			}
			auto column_id = column_id_entry.GetValue();
			auto column_entry = file.column_id_map.find(column_id);
			if (column_entry == file.column_id_map.end()) {
				throw InvalidInputException("Column id not found in Parquet map?");
			}
			const auto &column_field_entry = file.column_id_to_field_map.find(column_id);
			if (column_field_entry == file.column_id_to_field_map.end()) {
				continue;
			}

			auto &column = column_entry->second.get();
			auto &column_field = column_field_entry->second;
			DuckLakeColumnStats stats(column_field.second);
			// a skipped column reads its bounds only to check that they fit the table type
			auto check_bounds = column.bounds_type.id() != LogicalTypeId::INVALID;
			auto read_bounds = !column.skip_bounds || check_bounds;
			// Parquet defines no order for INT96, so neither kind of statistics bounds its values
			auto physical_type = GetStringOrEmpty(stats_entry.GetChildValue<12>());
			read_bounds = read_bounds && physical_type != "INT96";
			auto read_deprecated = DeprecatedStatsAreBounds(physical_type, column.duckdb_type);
			auto stats_min = stats_entry.GetChildValue<1>();
			if (read_bounds && stats_min.IsValid() &&
			    (read_deprecated || IsNewBound(stats_min, stats_entry.GetChildValue<10>())) &&
			    !IsInvalidString(column.duckdb_type, stats_min.GetValue())) {
				stats.has_min = true;
				stats.min = stats_min.GetValue().GetString();
				// files without the footer flag conservatively count as truncated
				auto min_is_exact = stats_entry.GetChildValue<8>();
				stats.min_is_exact = min_is_exact.IsValid() && min_is_exact.GetValue();
			}

			auto stats_max = stats_entry.GetChildValue<2>();
			if (read_bounds && stats_max.IsValid() &&
			    (read_deprecated || IsNewBound(stats_max, stats_entry.GetChildValue<11>())) &&
			    !IsInvalidString(column.duckdb_type, stats_max.GetValue())) {
				stats.has_max = true;
				stats.max = stats_max.GetValue().GetString();
				auto max_is_exact = stats_entry.GetChildValue<9>();
				stats.max_is_exact = max_is_exact.IsValid() && max_is_exact.GetValue();
			}
			if (check_bounds) {
				auto dropped_value = stats.CastBoundsFrom(column.bounds_type);
				if (dropped_value) {
					throw MappingError(column.path, file.filepath, table,
					                   StringUtil::Format("The value %s of type %s in the file does not fit type %s",
					                                      *dropped_value, column.bounds_type, stats.type));
				}
			}
			if (column.skip_bounds) {
				stats.ClearBounds();
			}

			stats.has_null_count = TryGetCount(stats_entry.GetChildValue<3>(), stats.null_count);
			stats.has_num_values = TryGetCount(stats_entry.GetChildValue<4>(), stats.num_values);

			auto compressed_size = stats_entry.GetChildValue<5>();
			if (compressed_size.IsValid()) {
				stats.column_size_bytes = compressed_size.GetValue();
			}

			if (stats.extra_stats && stats.extra_stats->GetStatsType() == DuckLakeExtraStatsType::GEOMETRY) {
				auto &geo_stats = stats.extra_stats->Cast<DuckLakeColumnGeoStats>();
				auto geo_bbox = stats_entry.GetChildValue<6>();
				if (geo_bbox.IsValid()) {
					auto &extent = geo_stats.extent;
					double *bounds[] = {&extent.x_min, &extent.x_max, &extent.y_min, &extent.y_max,
					                    &extent.z_min, &extent.z_max, &extent.m_min, &extent.m_max};
					idx_t bound_idx = 0;
					geo_bbox.ForEach([&](const VectorIterator<double>::ValueEntry &bound) {
						if (bound.IsValid()) {
							*bounds[bound_idx] = bound.GetValue();
						}
						bound_idx++;
					});
				} else {
					geo_stats.SetUnknownExtent();
				}
				auto geo_types = stats_entry.GetChildValue<7>();
				if (geo_types.IsValid()) {
					for (auto geo_type : geo_types.GetChildValues()) {
						geo_stats.geo_types.insert(geo_type.GetValue().GetString());
					}
				}
				// an empty list of types means that they are unknown
				if (geo_stats.geo_types.empty()) {
					geo_stats.SetUnknownTypes();
				}
			}

			column.column_stats.push_back(std::move(stats));
		}
		auto data_file = AddFileToTable(file);
		data_file.created_by_ducklake = false;
		if (data_file.row_count > 0) {
			written_files.push_back(std::move(data_file));
		}
	}
}

class DuckLakeParquetTypeChecker {
public:
	DuckLakeParquetTypeChecker(DuckLakeTableEntry &table, ParquetFileMetadata &file_metadata, const LogicalType &type,
	                           ParquetColumn &column_p, const string &prefix_p)
	    : table(table), file_metadata(file_metadata), source_type(column_p.duckdb_type), type(type), column(column_p),
	      prefix(prefix_p) {
	}

	DuckLakeTableEntry &table;
	ParquetFileMetadata &file_metadata;
	LogicalType source_type;
	const LogicalType &type;
	ParquetColumn &column;
	const string &prefix;

public:
	void CheckMatchingType();

private:
	void CheckDecimal();

	//! Called when a check fails
	void Fail();

private:
	//! Verify type is equivalent to one of the accepted types
	bool CheckTypes(const vector<LogicalType> &types);

private:
	vector<string> failures;
};

static string FormatExpectedError(const vector<LogicalType> &expected) {
	auto error = StringUtil::ToString(expected, ", ");
	return expected.size() > 1 ? "one of " + error : error;
}

//! The types of a file that a column of the type accepts
static vector<LogicalType> AcceptedSourceTypes(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::FLOAT:
		return {type.id()};
	case LogicalTypeId::SMALLINT:
		return {LogicalTypeId::SMALLINT, LogicalTypeId::UTINYINT, LogicalTypeId::TINYINT};
	case LogicalTypeId::INTEGER:
		return {LogicalTypeId::INTEGER, LogicalTypeId::USMALLINT, LogicalTypeId::SMALLINT, LogicalTypeId::UTINYINT,
		        LogicalTypeId::TINYINT};
	case LogicalTypeId::BIGINT:
		return {LogicalTypeId::BIGINT,   LogicalTypeId::UINTEGER, LogicalTypeId::INTEGER, LogicalTypeId::USMALLINT,
		        LogicalTypeId::SMALLINT, LogicalTypeId::UTINYINT, LogicalTypeId::TINYINT};
	case LogicalTypeId::USMALLINT:
		return {LogicalTypeId::USMALLINT, LogicalTypeId::UTINYINT};
	case LogicalTypeId::UINTEGER:
		return {LogicalTypeId::UINTEGER, LogicalTypeId::USMALLINT, LogicalTypeId::UTINYINT};
	case LogicalTypeId::UBIGINT:
		return {LogicalTypeId::UBIGINT, LogicalTypeId::UINTEGER, LogicalTypeId::USMALLINT, LogicalTypeId::UTINYINT};
	case LogicalTypeId::DOUBLE:
		return {LogicalTypeId::DOUBLE, LogicalTypeId::FLOAT};
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
		return {LogicalTypeId::TIMESTAMP_NS, LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_MS,
		        LogicalTypeId::TIMESTAMP_SEC};
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
		return {LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_MS, LogicalTypeId::TIMESTAMP_SEC};
	case LogicalTypeId::TIMESTAMP_TZ:
		return {LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIMESTAMP_TZ_NS};
	default:
		// any other type has to match exactly
		return {type};
	}
}

//! Whether a column of the type accepts a column of a file and holds each of its values
static bool AcceptsEveryValue(const LogicalType &type, const ParquetColumn &column) {
	auto &source_type = column.duckdb_type;
	if (type.id() == LogicalTypeId::DECIMAL && source_type.id() == LogicalTypeId::DECIMAL) {
		return BoundCastExpression::CastIsInvertible(source_type, type);
	}
	if (type.id() == LogicalTypeId::GEOMETRY && !StringUtil::StartsWith(column.logical_type, "Geometry")) {
		// the reader also reads the BLOB columns of GeoParquet v1 files as GEOMETRY
		return false;
	}
	if (!type.IsIntegral()) {
		return source_type == type;
	}
	auto types = AcceptedSourceTypes(type);
	return std::find(types.begin(), types.end(), source_type) != types.end();
}

bool DuckLakeParquetTypeChecker::CheckTypes(const vector<LogicalType> &types) {
	for (auto &type : types) {
		if (source_type == type) {
			return true;
		}
	}
	failures.push_back(StringUtil::Format("Expected %s, found type %s", FormatExpectedError(types), source_type));
	return false;
}

void DuckLakeParquetTypeChecker::Fail() {
	auto column_name = prefix.empty() ? column.name.GetIdentifierName() : prefix + "." + column.name;
	throw MappingError(column_name, file_metadata.filepath, table, StringUtil::Join(failures, "\n* "));
}

void DuckLakeParquetTypeChecker::CheckDecimal() {
	if (source_type.id() != LogicalTypeId::DECIMAL) {
		failures.push_back(StringUtil::Format("Expected type \"DECIMAL\" but found type \"%s\"", source_type));
		Fail();
	}
	auto source_scale = DecimalType::GetScale(source_type);
	auto source_precision = DecimalType::GetWidth(source_type);
	auto target_scale = DecimalType::GetScale(type);
	auto target_precision = DecimalType::GetWidth(type);

	if (source_scale > target_scale || source_precision > target_precision) {
		failures.push_back(StringUtil::Format("Incompatible decimal precision/scale - found precision %d, scale %d - "
		                                      "but table is defined with precision %d, scale %d",
		                                      source_precision, source_scale, target_precision, target_scale));
		Fail();
	}
}

void DuckLakeParquetTypeChecker::CheckMatchingType() {
	if (source_type.id() == LogicalTypeId::VARIANT && !column.is_variant) {
		failures.push_back(StringUtil::Format(
		    "Expected type \"%s\" but found a nested VARIANT column, which DuckLake does not add", type));
		Fail();
	}
	if (type.IsJSONType()) {
		if (!source_type.IsJSONType()) {
			failures.push_back(StringUtil::Format("Expected type \"JSON\" but found type \"%s\"", source_type));
			Fail();
		}
		return;
	}

	if (type.id() == LogicalTypeId::GEOMETRY) {
		if (StringUtil::StartsWith(column.logical_type, "Geography")) {
			// files of GEOGRAPHY columns carry no geometry types, which DuckLake would read as no geometries
			failures.push_back("Expected type \"GEOMETRY\" but found a GEOGRAPHY column, which DuckLake does not "
			                   "support yet");
			Fail();
		}
		// the reader also reads the BLOB columns of GeoParquet v1 files as GEOMETRY
		if (source_type.id() != LogicalTypeId::GEOMETRY || !StringUtil::StartsWith(column.logical_type, "Geometry")) {
			auto found_type = source_type.id() == LogicalTypeId::GEOMETRY ? LogicalType::BLOB : source_type;
			failures.push_back(StringUtil::Format(
			    "Expected type \"GEOMETRY\" but found type \"%s\". Is this a GeoParquet v1.*.* file? DuckLake only "
			    "supports GEOMETRY types stored in native Parquet(V3) format, not GeoParquet(v1.*.*)",
			    found_type));
			Fail();
		}
		return;
	}

	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		if (source_type.id() != type.id()) {
			failures.push_back(StringUtil::Format("Expected type \"%s\" but found type \"%s\"", type.ToString(),
			                                      source_type.ToString()));
			Fail();
		}
		break;
	case LogicalTypeId::DECIMAL:
		CheckDecimal();
		break;
	default:
		if (!CheckTypes(AcceptedSourceTypes(type))) {
			Fail();
		}
		break;
	}
}

const string &DuckLakeFileProcessor::GetHiveKey(const DuckLakeFieldId &field_id, const string &name) const {
	auto identity_key = identity_hive_keys.find(field_id.GetFieldIndex().index);
	return identity_key == identity_hive_keys.end() ? name : identity_key->second;
}

static optional_ptr<const ParquetColumn> FindColumn(const ParquetFileMetadata &file, const Identifier &name) {
	auto column = std::find_if(file.columns.begin(), file.columns.end(),
	                           [&](const unique_ptr<ParquetColumn> &column) { return column->name == name; });
	return column == file.columns.end() ? nullptr : column->get();
}

optional_ptr<const LogicalType> DuckLakeFileProcessor::GetHiveType(const ParquetFileMetadata &file,
                                                                   const string &hive_key, bool &allows_null) const {
	auto partition_key_type = partition_key_types.find(hive_key);
	if (partition_key_type != partition_key_types.end()) {
		allows_null = !not_null_partition_keys.count(hive_key);
		return &partition_key_type->second;
	}
	Identifier name(hive_key);
	auto &columns = table.GetColumns();
	if (!columns.ColumnExists(name)) {
		return nullptr;
	}
	auto &field_id = table.GetFieldId(columns.GetColumn(name).Physical());
	allows_null = !not_null_columns.count(field_id.GetFieldIndex().index);
	auto column = FindColumn(file, name);
	auto &column_name = column ? column->name : field_id.Name();
	return GetHiveKey(field_id, column_name.GetIdentifierName()) == hive_key ? &field_id.Type() : nullptr;
}

HivePathValues DuckLakeFileProcessor::GetHiveValues(const ParquetFileMetadata &file, const string &path) {
	HivePathValues result;
	if (!hive_partitioning) {
		return result;
	}
	for (auto &entry : HivePartitioning::Parse(path)) {
		auto allows_null = true;
		auto type = GetHiveType(file, entry.first, allows_null);
		if (!type) {
			continue;
		}
		try {
			auto value = HivePartitioning::GetValue(context, entry.first, entry.second, *type);
			result.valid = result.valid && !type->IsNested() && (allows_null || !value.IsNull());
			result.values.emplace(entry.first, std::move(value));
		} catch (InvalidInputException &) {
			result.valid = false;
		}
	}
	if (!partition_key_names.empty()) {
		// a partitioned table takes a value for each of its keys and for no other column
		auto &partition_fields = table.GetPartitionData()->fields;
		result.valid = result.valid && result.values.size() == partition_key_types.size();
		for (idx_t field_idx = 0; field_idx < partition_fields.size(); field_idx++) {
			auto value = result.values.find(partition_key_names[field_idx]);
			result.valid = result.valid && value != result.values.end() &&
			               IsValidTransformedHivePartitionValue(value->second, partition_fields[field_idx]);
		}
	}
	return result;
}

string DuckLakeFileProcessor::GetStoredPath(FileSystem &fs, const ParquetFileMetadata &file, const string &path,
                                            const string &canonical_path,
                                            const std::function<bool(const ParquetColumn &)> &can_have_null) {
	auto &catalog = transaction.GetCatalog();
	auto &data_path = catalog.DataPath();
	// a canonical directory with a separator at its end
	auto canonical_folder = [&](const string &folder) {
		return DuckLakeUtil::JoinPath(fs, DuckLakeUtil::CanonicalDirectory(fs, folder, canonical_directories),
		                              string());
	};
	auto canonical_data_path = data_path.empty() ? string() : canonical_folder(data_path);
	auto is_in_folder = [&](const string &folder) {
		return !folder.empty() && StringUtil::StartsWith(canonical_path, canonical_folder(folder));
	};
	auto file_in_data_path = is_in_folder(data_path);
	// a path in the data path begins with it as it is configured, also when the data path leads through a link
	auto join_data_path = [&](const string &file_path) {
		// on Windows a URL has another separator than any other path
		auto slashes = StringUtil::Replace(file_path, DuckLakeUtil::PathSeparator(fs, canonical_path), "/");
		return data_path + StringUtil::Replace(slashes, "/", catalog.PathSeparator(data_path));
	};
	auto own_path =
	    file_in_data_path ? join_data_path(canonical_path.substr(canonical_data_path.size())) : canonical_path;
	auto absolute_path = GetAbsolutePath(fs, path, canonical_path);
	if (absolute_path == canonical_path) {
		return own_path;
	}
	auto link = Path::FromString(absolute_path);
	auto folder = link.GetBase();
	auto link_path = folder;
	// the first folder of the path that lies in the data path, also by another name
	string lake_folder;
	idx_t lake_start = 0;
	for (auto &name : link.GetPathSegments()) {
		auto name_path = canonical_folder(folder);
		if (lake_folder.empty() && !data_path.empty() && StringUtil::StartsWith(name_path, canonical_data_path)) {
			lake_folder = name_path;
			lake_start = link_path.size();
		}
		name_path += name;
		folder = DuckLakeUtil::JoinPath(fs, folder, name);
		auto &path_on_disk = folder == absolute_path
		                         ? canonical_path
		                         : DuckLakeUtil::CanonicalDirectory(fs, folder, canonical_directories);
		// only the name of a link stays as it is written
		auto is_link = !DuckLakeUtil::IsSamePath(fs, name_path, path_on_disk);
		link_path += is_link ? name : path_on_disk.substr(name_path.size() - name.size());
		link_path += link.GetSeparator();
	}
	link_path.pop_back();
	auto link_values = GetHiveValues(file, link_path);
	auto link_in_data_path = false;
	if (!lake_folder.empty()) {
		auto lake_path = join_data_path(lake_folder.substr(canonical_data_path.size()) + link_path.substr(lake_start));
		auto lake_values = GetHiveValues(file, lake_path);
		// a link in front of the data path only counts for the value that it gives
		link_in_data_path = StringUtil::StartsWith(link_path, lake_folder) || link_values.ContainedIn(lake_values);
		if (link_in_data_path) {
			link_path = std::move(lake_path);
			link_values = std::move(lake_values);
		}
	}
	// a link elsewhere does not move with the data path
	if (!link_values.valid || (file_in_data_path && !link_in_data_path)) {
		return own_path;
	}
	auto own_values = GetHiveValues(file, own_path);
	if (!own_values.valid) {
		return link_path;
	}
	// the table reads a value that the link leaves out from the column of the file, if it takes this column
	for (auto &entry : own_values.values) {
		if (link_values.values.count(entry.first)) {
			continue;
		}
		auto allows_null = true;
		auto type = GetHiveType(file, entry.first, allows_null);
		auto column = FindColumn(file, Identifier(entry.first));
		if (!column || !AcceptsEveryValue(*type, *column) || (!allows_null && can_have_null(*column))) {
			return own_path;
		}
	}
	// set_option of the data path moves the files of the stored one, which OVERRIDE_DATA_PATH hides
	string stored_data_path;
	catalog.TryGetConfigOption("data_path", stored_data_path, DuckLakeOptionScope());
	// the lake owns a link in its data path to a file elsewhere
	auto is_lake_link = link_in_data_path && !file_in_data_path &&
	                    (DuckLakeUtil::IsRemotePath(stored_data_path) || !is_in_folder(stored_data_path));
	return is_lake_link || !link_values.ContainedIn(own_values) ? link_path : own_path;
}

//! The reader reads a repeated group of a single column without a LIST annotation as that column
static void CollapseRepeatedGroup(unique_ptr<ParquetColumn> &element) {
	if (element->repeated && element->converted_type.empty() && element->child_columns.size() == 1) {
		auto child = std::move(element->child_columns[0]);
		child->name = element->name;
		element = std::move(child);
	}
}

//! A repeated column without a LIST annotation is the only element of its own list
void DuckLakeFileProcessor::WrapRepeatedColumn(ParquetFileMetadata &file_metadata, ParquetColumn &column) {
	auto element = make_uniq<ParquetColumn>();
	element->column_id = column.column_id;
	element->name = Identifier(column.parquet_name);
	element->parquet_name = column.parquet_name;
	element->converted_type = column.converted_type;
	element->field_id = column.field_id;
	element->repeated = column.repeated;
	element->child_columns = std::move(column.child_columns);
	CollapseRepeatedGroup(element);
	if (element->column_id != DConstants::INVALID_INDEX) {
		file_metadata.column_id_map.find(element->column_id)->second = *element;
	}
	column.column_id = DConstants::INVALID_INDEX;
	column.child_columns.clear();
	column.child_columns.push_back(std::move(element));
}

unique_ptr<DuckLakeNameMapEntry> DuckLakeFileProcessor::MapColumn(ParquetFileMetadata &file_metadata,
                                                                  ParquetColumn &column,
                                                                  const DuckLakeFieldId &field_id, string prefix,
                                                                  bool repeated) {
	// check if types of the columns are compatible
	DuckLakeParquetTypeChecker type_checker(table, file_metadata, field_id.Type(), column, prefix);
	type_checker.CheckMatchingType();
	bool wrapped = field_id.Type().id() == LogicalTypeId::LIST && column.repeated && column.converted_type != "LIST";
	if (wrapped) {
		WrapRepeatedColumn(file_metadata, column);
	}

	if (!prefix.empty()) {
		prefix += ".";
	}
	prefix += column.name;
	column.path = prefix;

	auto map_entry = make_uniq<DuckLakeNameMapEntry>();
	map_entry->source_name = column.name.GetIdentifierName();
	map_entry->target_field_id = field_id.GetFieldIndex();

	// Store the mapping from column to field for later statistics processing
	file_metadata.column_id_to_field_map.emplace(column.column_id,
	                                             make_pair(field_id.GetFieldIndex(), field_id.Type()));
	if (column.is_variant) {
		file_metadata.variant_columns.emplace_back(field_id.GetFieldIndex(), column);
	}
	column.skip_bounds = skipped_fields.count(field_id.GetFieldIndex().index) > 0;
	auto &field_type = field_id.Type();
	auto bounds_survive = DuckLakeColumnStats::BoundsSurviveTypePromotion(column.duckdb_type, field_type);
	if (bounds_survive && field_type.id() == LogicalTypeId::DECIMAL) {
		// a decimal with fewer integer digits holds only some values of the file
		bounds_survive = BoundCastExpression::CastIsInvertible(column.duckdb_type, field_type);
	}
	if (!field_id.HasChildren() && column.duckdb_type != field_type && !bounds_survive) {
		column.bounds_type = column.duckdb_type;
	}

	// recursively remap children (if any)
	if (field_id.HasChildren()) {
		auto &field_children = field_id.Children();
		switch (field_id.Type().id()) {
		case LogicalTypeId::STRUCT:
			map_entry->child_entries =
			    MapColumns(file_metadata, column.child_columns, field_id.Children(), prefix, repeated, true);
			break;
		case LogicalTypeId::LIST: {
			// the element is the repeated child, or its only column, as the reader reads them
			auto &element = column.child_columns[0];
			if (!wrapped) {
				CollapseRepeatedGroup(element);
			}
			element->duckdb_type = ListType::GetChildType(column.duckdb_type);
			map_entry->child_entries.push_back(MapColumn(file_metadata, *element, *field_children[0], prefix, true));
			break;
		}
		case LogicalTypeId::MAP: {
			// skip the repeated element between the map and its children, the first of which is the key
			auto &key_value = column.child_columns[0]->child_columns;
			if (key_value.size() == 2 && field_children[1]->Name() == key_value[0]->name &&
			    field_children[0]->Name() == key_value[1]->name) {
				key_value[0]->name = field_children[0]->Name();
				key_value[1]->name = field_children[1]->Name();
			}
			map_entry->child_entries = MapColumns(file_metadata, key_value, field_id.Children(), prefix, true, true);
			break;
		}
		default:
			throw InvalidInputException("Unsupported nested type %s for add files", field_id.Type());
		}
	}

	return map_entry;
}

static optional_idx GetIdentityPartitionKeyIndex(optional_ptr<DuckLakePartition> partition_data,
                                                 FieldIndex field_index) {
	if (!partition_data) {
		return optional_idx();
	}
	for (auto &field : partition_data->fields) {
		if (field.field_id == field_index && field.transform.type == DuckLakeTransformType::IDENTITY) {
			return optional_idx(field.partition_key_index);
		}
	}
	return optional_idx();
}

unique_ptr<DuckLakeNameMapEntry> DuckLakeFileProcessor::MapHiveColumn(ParquetFileMetadata &file_metadata,
                                                                      const DuckLakeFieldId &field_id,
                                                                      const string &hive_key, const Value &hive_value) {
	auto &target_type = field_id.Type();
	auto target_field_id = field_id.GetFieldIndex();

	if (target_type.IsNested()) {
		throw InvalidInputException("Type \"%s\" is not supported for hive partitioning", target_type);
	}

	string error;
	auto cast_result = hive_value.DefaultTryCastAs(target_type, &error);
	if (!cast_result) {
		// LCOV_EXCL_START
		throw InvalidInputException("Column %s exists as a hive partition with value \"%s\", but this value cannot "
		                            "be cast to the column type \"%s\"",
		                            field_id.Name(), hive_value.ToString(), field_id.Type());
		// LCOV_EXCL_STOP
	}

	// Store the hive partition information for later statistics processing
	DuckLakeTransform transform;
	transform.type = DuckLakeTransformType::IDENTITY;
	auto partition_key_index = GetIdentityPartitionKeyIndex(table.GetPartitionData(), target_field_id);
	file_metadata.hive_partition_values.emplace_back(
	    HivePartition {target_field_id, field_id.Type(), hive_value, transform, partition_key_index});

	// the reader takes the value of the hive key in the source name
	auto result = make_uniq<DuckLakeNameMapEntry>();
	result->source_name = hive_key;
	result->target_field_id = target_field_id;
	result->hive_partition = true;
	return result;
}

bool DuckLakeFileProcessor::TryMapHiveColumn(ParquetFileMetadata &file_metadata, bool nested, const string &name,
                                             const DuckLakeFieldId &field_id,
                                             vector<unique_ptr<DuckLakeNameMapEntry>> &column_maps) {
	// hive partitions only name top-level columns
	if (nested) {
		return false;
	}
	auto &hive_key = GetHiveKey(field_id, name);
	auto hive_entry = hive_partitions.find(hive_key);
	if (hive_entry == hive_partitions.end()) {
		return false;
	}
	auto hive_value = HivePartitioning::GetValue(context, hive_key, hive_entry->second, field_id.Type());
	column_maps.push_back(MapHiveColumn(file_metadata, field_id, hive_key, hive_value));
	return true;
}

void DuckLakeFileProcessor::MapColumnStats(ParquetFileMetadata &file_metadata, DuckLakeDataFile &result) {
	// Process statistics for regular parquet columns
	for (auto &entry : file_metadata.column_id_to_field_map) {
		auto column_id = entry.first;
		const auto &column_entry = file_metadata.column_id_map.find(column_id);
		if (column_entry == file_metadata.column_id_map.end()) {
			// Column not found because it's either not mapped to any table column or it's a nested column
			continue;
		}
		auto &column = column_entry->second.get();
		auto field_index = entry.second.first;

		if (!column.column_stats.empty()) {
			auto &stats_list = column.column_stats;
			for (auto &stats : stats_list) {
				CheckNotNullStats(field_index, stats);
			}
			auto aggregated = stats_list[0];
			for (idx_t i = 1; i < stats_list.size(); i++) {
				aggregated.MergeStats(stats_list[i]);
			}
			if (!aggregated.has_null_count) {
				CheckNotNullValues(file_metadata, column, field_index);
			}
			result.column_stats.emplace(field_index, std::move(aggregated));
		}
	}

	for (auto &entry : file_metadata.variant_columns) {
		CheckNotNullValues(file_metadata, entry.second.get(), entry.first);
		// the shredded statistics of the file are not read, so the table loses its VARIANT bounds
		result.column_stats.emplace(entry.first, DuckLakeColumnStats(LogicalType::VARIANT()));
	}

	// Process statistics for hive partition columns
	for (auto &entry : file_metadata.hive_partition_values) {
		if (entry.transform.type != DuckLakeTransformType::IDENTITY) {
			// Transformed folder values are not source column values, so no statistics from them
			continue;
		}

		auto hive_stats = ConstantColumnStats(file_metadata, entry.field_index, entry.field_type, entry.hive_value);
		CheckNotNullStats(entry.field_index, hive_stats);
		result.column_stats.emplace(entry.field_index, std::move(hive_stats));
	}

	for (auto &missing : file_metadata.missing_columns) {
		missing.AddStats(file_metadata.row_count.GetIndex(), result.column_stats);
		auto missing_stats = result.column_stats.find(missing.field_index);
		if (missing_stats != result.column_stats.end()) {
			CheckNotNullStats(missing.field_index, missing_stats->second);
		}
	}
}

void DuckLakeFileProcessor::CheckNotNullStats(FieldIndex field_index, const DuckLakeColumnStats &stats) const {
	if (!stats.has_null_count || stats.null_count == 0) {
		return;
	}
	auto column_name = not_null_columns.find(field_index.index);
	if (column_name == not_null_columns.end()) {
		return;
	}
	table.ThrowNotNullViolation(column_name->second);
}

void DuckLakeFileProcessor::CheckNotNullValues(const ParquetFileMetadata &file_metadata, const ParquetColumn &column,
                                               FieldIndex field_index) const {
	auto column_name = not_null_columns.find(field_index.index);
	if (column_name == not_null_columns.end()) {
		return;
	}
	// without a null count in the footer the column itself is read
	DuckLakeFileData file;
	file.path = file_metadata.filepath;
	ParquetFileScanner scanner(context, file);
	auto column_idx = scanner.FindColumn(column.name);
	if (!column_idx.IsValid()) {
		throw InternalException("Column %s not found in file \"%s\"", column.name, file.path);
	}
	scanner.SetColumnIds({column_idx.GetIndex()});
	DataChunk chunk;
	chunk.Initialize(context, {scanner.GetTypes()[column_idx.GetIndex()]});
	while (scanner.Scan(chunk)) {
		if (VectorOperations::HasNull(chunk.data[0])) {
			table.ThrowNotNullViolation(column_name->second);
		}
	}
}

DuckLakeColumnStats DuckLakeFileProcessor::ConstantColumnStats(const ParquetFileMetadata &file_metadata,
                                                               FieldIndex field_index, const LogicalType &field_type,
                                                               const Value &value) const {
	auto column_stats = DuckLakeColumnStats::FromConstant(field_type, value, file_metadata.row_count.GetIndex());
	if (skipped_fields.count(field_index.index)) {
		// a skipped column records counts but not the value
		column_stats.ClearBounds();
	}
	return column_stats;
}

vector<unique_ptr<DuckLakeNameMapEntry>> DuckLakeFileProcessor::MapColumns(
    ParquetFileMetadata &file_metadata, vector<unique_ptr<ParquetColumn>> &parquet_columns,
    const vector<unique_ptr<DuckLakeFieldId>> &field_ids, const string &prefix, bool repeated, bool nested) {
	// create a top-level map of columns
	identifier_map_t<const_reference<DuckLakeFieldId>> field_id_map;
	for (auto &field_id : field_ids) {
		field_id_map.emplace(field_id->Name(), *field_id);
	}
	vector<unique_ptr<DuckLakeNameMapEntry>> column_maps;
	for (auto &col : parquet_columns) {
		// find the top-level column to map to
		auto entry = field_id_map.find(col->name);
		if (entry == field_id_map.end()) {
			if (ignore_extra_columns) {
				continue;
			}
			throw InvalidInputException("Column \"%s%s\" exists in file \"%s\" but was not found in table %s\n* "
			                            "Set ignore_extra_columns => true to add the file anyway",
			                            prefix.empty() ? prefix : prefix + ".", col->name.GetIdentifierName(),
			                            file_metadata.filepath, table.name);
		}
		if (!TryMapHiveColumn(file_metadata, nested, col->name.GetIdentifierName(), entry->second.get(), column_maps)) {
			column_maps.push_back(MapColumn(file_metadata, *col, entry->second.get(), prefix, repeated));
		}
		field_id_map.erase(entry);
	}
	for (auto &entry : field_id_map) {
		auto &field_id = entry.second.get();
		// column does not exist in the file - check hive partitions
		if (TryMapHiveColumn(file_metadata, nested, field_id.Name().GetIdentifierName(), field_id, column_maps)) {
			continue;
		}
		// column does not exist - check if we are ignoring missing columns
		if (!allow_missing) {
			throw InvalidInputException("Column \"%s%s\" exists in table %s but was not found in file \"%s\"\n* Set "
			                            "allow_missing => true to allow missing fields and columns",
			                            prefix.empty() ? prefix : prefix + ".", field_id.Name().GetIdentifierName(),
			                            table.name, file_metadata.filepath);
		}
		DuckLakeMissingField::Collect(field_id, field_id.GetColumnData().initial_default.IsNull(), repeated,
		                              file_metadata.missing_columns);
	}
	return column_maps;
}

static bool IsDuckLakeInternalColumn(const string &name) {
	return name == "duckdb_schema" || StringUtil::StartsWith(name, "_ducklake_internal_");
}

void DuckLakeFileProcessor::CollectLiveFieldIds(const vector<unique_ptr<DuckLakeFieldId>> &field_ids,
                                                unordered_set<idx_t> &result) {
	for (auto &field_id : field_ids) {
		result.insert(field_id->GetFieldIndex().index);
		CollectLiveFieldIds(field_id->Children(), result);
	}
}

static bool HasFieldIdNotGivenOut(const vector<unique_ptr<ParquetColumn>> &columns, idx_t next_column_id) {
	for (auto &column : columns) {
		if (!IsDuckLakeInternalColumn(column->parquet_name) && column->field_id.IsValid() &&
		    column->field_id.GetIndex() >= next_column_id) {
			return true;
		}
		if (HasFieldIdNotGivenOut(column->child_columns, next_column_id)) {
			return true;
		}
	}
	return false;
}

//! Whether another writer such as Iceberg wrote the file: it has a field id the table never gave out, and none of the
//! internal columns that DuckLake writes
static bool HasForeignFieldIds(const vector<unique_ptr<ParquetColumn>> &columns, idx_t next_column_id) {
	for (auto &column : columns) {
		if (StringUtil::StartsWith(column->parquet_name, "_ducklake_internal_")) {
			return false;
		}
	}
	return HasFieldIdNotGivenOut(columns, next_column_id);
}

void DuckLakeFileProcessor::ValidateParquetFieldIds(const ParquetFileMetadata &file,
                                                    const vector<unique_ptr<ParquetColumn>> &columns,
                                                    const unordered_set<idx_t> &live_field_ids, const string &prefix) {
	for (auto &column : columns) {
		const auto full_name =
		    prefix.empty() ? column->parquet_name : StringUtil::Format("%s.%s", prefix, column->parquet_name);
		if (!IsDuckLakeInternalColumn(column->parquet_name) && column->field_id.IsValid()) {
			const auto source_field_id = column->field_id.GetIndex();
			if (live_field_ids.find(source_field_id) == live_field_ids.end()) {
				throw InvalidInputException(
				    "Parquet field ID mismatch for column \"%s\" in file \"%s\": field ID %d is not a live field in "
				    "table %s",
				    full_name, file.filepath, source_field_id, table.name);
			}
		}
		ValidateParquetFieldIds(file, column->child_columns, live_field_ids, full_name);
	}
}

void DuckLakeFileProcessor::MapPartitionColumns(ParquetFileMetadata &file) {
	auto partition_data = table.GetPartitionData();
	if (!partition_data) {
		return;
	}

	const auto &field_data = table.GetFieldData();
	for (idx_t field_idx = 0; field_idx < partition_data->fields.size(); field_idx++) {
		auto &partition_field = partition_data->fields[field_idx];
		if (partition_field.transform.type == DuckLakeTransformType::IDENTITY) {
			// handled by MapColumns via MapHiveColumn
			continue;
		}
		auto field_id = field_data.GetByFieldIndex(partition_field.field_id);
		auto &partition_key_name = partition_key_names[field_idx];
		auto hive_entry = hive_partitions.find(partition_key_name);
		if (hive_entry == hive_partitions.end()) {
			// key not found in the file path
			continue;
		}
		// Get the correct type for the partition key based on the transform
		// For YEAR/MONTH/DAY/HOUR transforms, the type is BIGINT, not the source column type
		auto partition_key_type =
		    DuckLakePartitionUtils::GetPartitionKeyType(partition_field.transform.type, field_id->Type());
		auto hive_value =
		    HivePartitioning::GetValue(context, partition_key_name, hive_entry->second, partition_key_type);
		file.hive_partition_values.emplace_back(HivePartition {partition_field.field_id, partition_key_type, hive_value,
		                                                       partition_field.transform,
		                                                       optional_idx(partition_field.partition_key_index)});
	}
}

void DuckLakeFileProcessor::DetermineMapping(ParquetFileMetadata &file) {
	if (hive_partitioning) {
		// we are mapping hive partitions - check if there are any hive partitioned columns
		hive_partitions = HivePartitioning::Parse(file.filepath);
	}

	MapPartitionColumns(file);

	// columns map by name, the ids of another writer's file are not DuckLake's
	if (!HasForeignFieldIds(file.columns, table.GetNextColumnId(transaction))) {
		// a file this table wrote only has ids it gave out, so one with an id of a dropped column cannot be added
		unordered_set<idx_t> live_field_ids;
		CollectLiveFieldIds(table.GetFieldData().GetFieldIds(), live_field_ids);
		ValidateParquetFieldIds(file, file.columns, live_field_ids);
	}

	file.map_entries = MapColumns(file, file.columns, table.GetFieldData().GetFieldIds());
	if (file.map_entries.empty()) {
		throw InvalidInputException("File \"%s\" has no columns that match table %s", file.filepath, table.name);
	}
}

DuckLakeDataFile DuckLakeFileProcessor::AddFileToTable(ParquetFileMetadata &file) {
	DuckLakeDataFile result;
	result.file_name = file.filepath;
	result.row_count = file.row_count.GetIndex();
	result.file_size_bytes = file.file_size_bytes.GetIndex();
	result.footer_size = file.footer_size.GetIndex();
	result.row_group_count = file.row_group_count;

	auto name_map = make_uniq<DuckLakeNameMap>();
	name_map->table_id = table.GetTableId();
	MapColumnStats(file, result);
	name_map->column_maps = std::move(file.map_entries);

	// we successfully mapped this file - register the name map and refer to it in the file
	result.mapping_id = transaction.AddNameMap(std::move(name_map));

	const auto partition_data = table.GetPartitionData().get();
	// RESET PARTITIONED BY leaves a spec without fields until its commit, files added after it are not partitioned
	if (partition_data && !partition_data->fields.empty()) {
		bool invalid_partition = false;
		if (file.hive_partition_values.size() != partition_data->fields.size()) {
			invalid_partition = true;
		} else {
			vector<bool> found_partition_keys(partition_data->fields.size(), false);
			for (const auto &hive_partition_value : file.hive_partition_values) {
				if (!hive_partition_value.partition_key_index.IsValid()) {
					invalid_partition = true;
					break;
				}
				auto partition_key_index = hive_partition_value.partition_key_index.GetIndex();
				if (partition_key_index >= partition_data->fields.size() || found_partition_keys[partition_key_index]) {
					// LCOV_EXCL_START
					invalid_partition = true;
					break;
					// LCOV_EXCL_STOP
				}
				optional_ptr<const DuckLakePartitionField> partition_field;
				for (const auto &field : partition_data->fields) {
					if (field.partition_key_index == partition_key_index) {
						partition_field = &field;
						break;
					}
				}
				if (!partition_field || partition_field->field_id != hive_partition_value.field_index ||
				    !(partition_field->transform == hive_partition_value.transform)) {
					// LCOV_EXCL_START
					invalid_partition = true;
					break;
					// LCOV_EXCL_STOP
				}
				if (!IsValidTransformedHivePartitionValue(hive_partition_value.hive_value, *partition_field)) {
					invalid_partition = true;
					break;
				}
				found_partition_keys[partition_key_index] = true;
			}
		}
		if (invalid_partition) {
			throw InvalidInputException("File \"%s\" contains an invalid partition value for the table configuration.",
			                            file.filepath);
		}
		for (auto &hive_partition : file.hive_partition_values) {
			result.partition_values.push_back(
			    {hive_partition.partition_key_index.GetIndex(), hive_partition.hive_value});
		}
		result.partition_id = partition_data->partition_id;
	}
	return result;
}

vector<DuckLakeDataFile> DuckLakeFileProcessor::AddFiles(const vector<string> &globs) {
	// Process files directly to DuckLakeDataFile format to minimize peak memory usage
	// Each file's intermediate metadata is discarded immediately after processing
	vector<DuckLakeDataFile> written_files;
	for (auto &glob : globs) {
		ReadParquetFullMetadata(glob, written_files);
	}
	return written_files;
}

static void DuckLakeAddDataFilesExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DuckLakeAddDataFilesData>();
	auto &transaction = DuckLakeTransaction::Get(context, bind_data.catalog);
	DuckLakeFileProcessor processor(transaction, context, bind_data);
	auto files_to_add = processor.AddFiles(bind_data.paths);
	transaction.AppendFiles(bind_data.table.GetTableId(), std::move(files_to_add));
}

TableFunctionSet DuckLakeAddDataFilesFunction::GetFunctions() {
	return DuckLakeDataFilesBindData::GetFunctions("ducklake_add_data_files", DuckLakeAddDataFilesExecute,
	                                               DuckLakeAddDataFilesBind, [](TypedKwargs &options) {
		                                               options.Add("allow_missing", LogicalType::BOOLEAN)
		                                                   .Add("ignore_extra_columns", LogicalType::BOOLEAN)
		                                                   .Add("hive_partitioning", LogicalType::BOOLEAN)
		                                                   .Add("schema", LogicalType::VARCHAR);
	                                               });
}

} // namespace duckdb
