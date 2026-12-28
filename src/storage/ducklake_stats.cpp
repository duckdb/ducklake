#include "storage/ducklake_stats.hpp"
#include "common/ducklake_data_file.hpp"
#include "storage/ducklake_field_data.hpp"
#include "storage/ducklake_geo_stats.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "storage/ducklake_variant_stats.hpp"
#include "duckdb/common/types/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"

namespace duckdb {

DuckLakeColumnExtraStats::DuckLakeColumnExtraStats(DuckLakeExtraStatsType stats_type) : stats_type(stats_type) {
}

DuckLakeColumnStats::DuckLakeColumnStats(LogicalType type_p) : type(std::move(type_p)) {
	if (type.id() == LogicalTypeId::GEOMETRY) {
		extra_stats = make_uniq<DuckLakeColumnGeoStats>();
	}
	if (type.id() == LogicalTypeId::VARIANT) {
		extra_stats = make_uniq<DuckLakeColumnVariantStats>();
	}
}

DuckLakeColumnStats::DuckLakeColumnStats(const DuckLakeColumnStats &other) {
	type = other.type;
	CopyMinFrom(other);
	CopyMaxFrom(other);
	null_count = other.null_count;
	num_values = other.num_values;
	column_size_bytes = other.column_size_bytes;
	contains_nan = other.contains_nan;
	has_null_count = other.has_null_count;
	has_num_values = other.has_num_values;
	any_valid = other.any_valid;
	bounds_unknown = other.bounds_unknown;
	has_contains_nan = other.has_contains_nan;

	if (other.extra_stats) {
		extra_stats = other.extra_stats->Copy();
	}
}

// LCOV_EXCL_START
DuckLakeColumnStats &DuckLakeColumnStats::operator=(const DuckLakeColumnStats &other) {
	if (this != &other) {
		*this = DuckLakeColumnStats(other);
	}
	return *this;
}
// LCOV_EXCL_STOP

unique_ptr<DuckLakeTableStats>
DuckLakeTableStats::FromGlobalStats(const DuckLakeGlobalStatsInfo &stats,
                                    const std::function<optional_ptr<const LogicalType>(FieldIndex)> &get_column_type) {
	auto result = make_uniq<DuckLakeTableStats>();
	result->record_count = stats.record_count;
	result->record_count_unknown = stats.record_count_unknown;
	result->next_row_id = stats.next_row_id;
	result->table_size_bytes = stats.table_size_bytes;
	for (auto &col_stats : stats.column_stats) {
		auto type = get_column_type(col_stats.column_id);
		if (!type) {
			continue;
		}
		result->column_stats.emplace(col_stats.column_id,
		                             DuckLakeColumnStats::FromGlobalStats(*type, col_stats, stats.MayHaveRows()));
	}
	return result;
}

DuckLakeColumnStats DuckLakeColumnStats::FromGlobalStats(const LogicalType &type,
                                                         const DuckLakeGlobalColumnStatsInfo &col,
                                                         bool table_has_rows) {
	DuckLakeColumnStats stats(type);
	// the stored statistics of a nested column do not show its NULL values
	stats.has_null_count = col.has_contains_null && !type.IsNested();
	if (stats.has_null_count) {
		stats.null_count = col.contains_null ? 1 : 0;
	}
	stats.has_contains_nan = col.has_contains_nan;
	if (col.has_contains_nan) {
		stats.contains_nan = col.contains_nan;
	}
	stats.has_min = col.has_min;
	if (col.has_min) {
		stats.min = col.min_val;
	}
	stats.has_max = col.has_max;
	if (col.has_max) {
		stats.max = col.max_val;
	}
	stats.min_is_exact = col.min_is_exact;
	stats.max_is_exact = col.max_is_exact;
	stats.any_valid = stats.has_min || stats.has_max || col.has_extra_stats;
	// absent bounds on nonempty tables are unknown
	stats.bounds_unknown = !stats.any_valid && table_has_rows;
	if (col.has_extra_stats && stats.extra_stats) {
		stats.extra_stats->Deserialize(col.extra_stats);
	}
	return stats;
}

DuckLakeColumnStats DuckLakeColumnStats::FromConstant(const LogicalType &type, const Value &value, idx_t count) {
	DuckLakeColumnStats stats(type);
	stats.has_num_values = true;
	stats.num_values = count;
	stats.has_null_count = true;
	if (value.IsNull()) {
		stats.null_count = count;
		stats.any_valid = false;
	} else if (count == 0) {
		stats.any_valid = false;
	} else {
		stats.min = stats.max = value.ToString();
		stats.has_min = stats.has_max = true;
		stats.min_is_exact = stats.max_is_exact = true;
		stats.TruncateStringBounds();
	}
	return stats;
}

void DuckLakeColumnStats::CopyMinFrom(const DuckLakeColumnStats &other) {
	min = other.min;
	has_min = other.has_min;
	min_is_exact = other.min_is_exact;
}

void DuckLakeColumnStats::CopyMaxFrom(const DuckLakeColumnStats &other) {
	max = other.max;
	has_max = other.has_max;
	max_is_exact = other.max_is_exact;
}

void DuckLakeMissingField::Collect(const DuckLakeFieldId &field_id, bool reads_null, bool repeated,
                                   vector<DuckLakeMissingField> &result) {
	if (!field_id.HasChildren()) {
		result.push_back(DuckLakeMissingField {field_id.GetFieldIndex(), field_id.Type(), reads_null, repeated});
		return;
	}
	// the fields of a missing parent read as NULL
	for (auto &child : field_id.Children()) {
		Collect(*child, true, repeated, result);
	}
}

void DuckLakeMissingField::AddStats(idx_t count, map<FieldIndex, DuckLakeColumnStats> &result) const {
	if (reads_null) {
		auto stats = DuckLakeColumnStats::FromConstant(field_type, Value(field_type), count);
		if (repeated) {
			stats.has_num_values = false;
			stats.has_null_count = false;
		}
		result.emplace(field_index, std::move(stats));
		return;
	}
	// the statistics of a non NULL default are left unknown, variant statistics without fields already are
	DuckLakeColumnStats unknown_stats(field_type);
	if (unknown_stats.extra_stats && unknown_stats.extra_stats->GetStatsType() == DuckLakeExtraStatsType::GEOMETRY) {
		auto &geo_stats = unknown_stats.extra_stats->Cast<DuckLakeColumnGeoStats>();
		geo_stats.SetUnknownExtent();
		geo_stats.SetUnknownTypes();
	}
	result.emplace(field_index, std::move(unknown_stats));
}

//! The Parquet writer stores string bounds of at most this many bytes
static constexpr idx_t MAX_STRING_STATISTICS_SIZE = 256;

static bool IsCharacterStart(char c) {
	return (c & 0xc0) != 0x80;
}

//! A prefix that ends at a character boundary stays a lower bound
static string TruncateMin(const string &value) {
	idx_t size = MAX_STRING_STATISTICS_SIZE;
	for (; size > 0; size--) {
		if (IsCharacterStart(value[size])) {
			break;
		}
	}
	return value.substr(0, size);
}

//! A prefix stays an upper bound when its last ASCII byte is incremented
static bool TryTruncateMax(const string &value, string &result) {
	idx_t increment_pos = MAX_STRING_STATISTICS_SIZE;
	for (; increment_pos > 0; increment_pos--) {
		if (static_cast<data_t>(value[increment_pos - 1]) < 0x7F) {
			break;
		}
	}
	if (increment_pos == 0) {
		return false;
	}
	result = value.substr(0, increment_pos);
	result[increment_pos - 1]++;
	return true;
}

void DuckLakeColumnStats::TruncateStringBounds() {
	if (type.id() != LogicalTypeId::VARCHAR) {
		return;
	}
	if (has_max && max.size() > MAX_STRING_STATISTICS_SIZE) {
		string truncated;
		if (!TryTruncateMax(max, truncated)) {
			// the Parquet writer stores no bounds for such a column
			ClearBounds();
			return;
		}
		max = std::move(truncated);
		max_is_exact = false;
	}
	if (has_min && min.size() > MAX_STRING_STATISTICS_SIZE) {
		min = TruncateMin(min);
		min_is_exact = false;
	}
}

void DuckLakeColumnStats::ClearBounds() {
	min.clear();
	max.clear();
	has_min = false;
	has_max = false;
	min_is_exact = false;
	max_is_exact = false;
	contains_nan = false;
	has_contains_nan = false;
}

void DuckLakeColumnStats::WidenFloatBounds() {
	if (type.id() != LogicalTypeId::FLOAT) {
		return;
	}
	type = LogicalType::DOUBLE;
	CastBoundsFrom(LogicalType::FLOAT);
}

static bool TryCastBound(string &bound, const LogicalType &source, const LogicalType &target) {
	auto source_value = TryCastStatsBound(bound, source);
	if (!source_value) {
		return false;
	}
	auto target_value = source_value->DefaultTryCastAs(target);
	if (!target_value) {
		return false;
	}
	bound = target_value->ToString();
	return true;
}

optional<string> DuckLakeColumnStats::CastBoundsFrom(const LogicalType &source) {
	optional<string> dropped_value;
	if (has_min && !TryCastBound(min, source, type)) {
		if (min_is_exact) {
			dropped_value = min;
		}
		min.clear();
		has_min = false;
		min_is_exact = false;
	}
	if (has_max && !TryCastBound(max, source, type)) {
		if (!dropped_value && max_is_exact) {
			dropped_value = max;
		}
		max.clear();
		has_max = false;
		max_is_exact = false;
	}
	return dropped_value;
}

bool DuckLakeColumnStats::BoundsSurviveTypePromotion(const LogicalType &source, const LogicalType &target) {
	// bound strings reread exactly at wider types
	if (source.IsIntegral() && target.IsIntegral()) {
		return true;
	}
	return source.id() == LogicalTypeId::DECIMAL && target.id() == LogicalTypeId::DECIMAL;
}

optional<Value> TryCastStatsBound(const string &bound, const LogicalType &type) {
	if (StatsBoundsRequireOffset(type)) {
		timestamp_t result;
		bool has_offset;
		string_t time_zone;
		auto cast_result =
		    Timestamp::TryConvertTimestampTZ(bound.c_str(), bound.size(), result, true, has_offset, time_zone);
		if (cast_result != TimestampCastResult::SUCCESS || (!has_offset && result.IsFinite())) {
			return nullopt;
		}
	}
	return Value(bound).DefaultTryCastAs(type);
}

bool StatsBoundLessThan(const Value &left, const Value &right) {
	if (left.type().id() == LogicalTypeId::TIME_TZ) {
		return left.GetValue<dtime_tz_t>() < right.GetValue<dtime_tz_t>();
	}
	return left < right;
}

//! Returns false when either bound is unknown
static bool TryCompareBounds(const LogicalType &type, const string &left, const string &right, int32_t &result) {
	if (!RequiresValueComparison(type)) {
		// for other types we can compare the strings directly
		result = left < right ? -1 : (left == right ? 0 : 1);
		return true;
	}
	// for numerics/temporals we need to parse the stats
	auto left_value = TryCastStatsBound(left, type);
	auto right_value = TryCastStatsBound(right, type);
	if (!left_value || !right_value) {
		return false;
	}
	result = StatsBoundLessThan(*left_value, *right_value) ? -1 : (*left_value == *right_value ? 0 : 1);
	return true;
}

void DuckLakeColumnStats::MergeBound(const DuckLakeColumnStats &new_stats, bool is_min) {
	auto &has_bound = is_min ? has_min : has_max;
	auto &bound = is_min ? min : max;
	auto &bound_is_exact = is_min ? min_is_exact : max_is_exact;
	auto &new_bound = is_min ? new_stats.min : new_stats.max;
	auto new_has_bound = is_min ? new_stats.has_min : new_stats.has_max;
	auto new_bound_is_exact = is_min ? new_stats.min_is_exact : new_stats.max_is_exact;
	if (!new_has_bound) {
		has_bound = false;
		return;
	}
	if (!has_bound) {
		return;
	}
	int32_t comparison;
	if (!TryCompareBounds(type, new_bound, bound, comparison)) {
		has_bound = false;
		return;
	}
	if (comparison == 0) {
		bound_is_exact = bound_is_exact && new_bound_is_exact;
	} else if ((comparison < 0) == is_min) {
		bound = new_bound;
		bound_is_exact = new_bound_is_exact;
	}
}

static void MergeExtraStats(unique_ptr<DuckLakeColumnExtraStats> &extra_stats, const DuckLakeColumnStats &new_stats) {
	if (!new_stats.extra_stats) {
		return;
	}
	if (extra_stats) {
		extra_stats->Merge(*new_stats.extra_stats);
	} else {
		extra_stats = new_stats.extra_stats->Copy();
	}
}

void DuckLakeColumnStats::MergeStats(const DuckLakeColumnStats &new_stats) {
	// bounds stored by older versions can be longer than the ones written now
	TruncateStringBounds();
	// the null state has to be read before the counts of the source are added to it
	bool adopt_bounds = !bounds_unknown && has_num_values && has_null_count && num_values == null_count;
	bool types_differ = type != new_stats.type;
	bool bounds_survive = !types_differ || BoundsSurviveTypePromotion(type, new_stats.type);
	if (types_differ) {
		type = new_stats.type;
	}
	// a count or the NaN flag stays known only if both stats know it
	has_null_count = has_null_count && new_stats.has_null_count;
	null_count += has_null_count ? new_stats.null_count : 0;
	has_num_values = has_num_values && new_stats.has_num_values;
	num_values += has_num_values ? new_stats.num_values : 0;
	column_size_bytes += new_stats.column_size_bytes;
	has_contains_nan = has_contains_nan && new_stats.has_contains_nan;
	contains_nan = contains_nan || (has_contains_nan && new_stats.contains_nan);

	if (!new_stats.AnyValid()) {
		// all values in the source are NULL - don't update min/max
		if (!bounds_survive) {
			has_min = false;
			has_max = false;
			bounds_unknown = true;
		}
		return;
	}
	if (adopt_bounds || !AnyValid()) {
		if (bounds_unknown) {
			// invalidated bounds
			return;
		}
		// all values in the current stats are null - copy the min/max
		CopyMinFrom(new_stats);
		CopyMaxFrom(new_stats);
		any_valid = true;
	} else if (!bounds_survive) {
		// bounds do not survive this retype
		has_min = false;
		has_max = false;
		bounds_unknown = true;
	} else {
		MergeBound(new_stats, true);
		MergeBound(new_stats, false);
	}
	// the source can be a file written by another writer, which stores longer bounds
	TruncateStringBounds();
	MergeExtraStats(extra_stats, new_stats);
}

void DuckLakeTableStats::MergeStats(FieldIndex col_id, const DuckLakeColumnStats &file_stats) {
	auto entry = column_stats.find(col_id);
	if (entry == column_stats.end()) {
		column_stats.insert(make_pair(col_id, file_stats)).first->second.TruncateStringBounds();
		return;
	}
	// merge the stats
	auto &current_stats = entry->second;
	current_stats.MergeStats(file_stats);
}

void DuckLakeTableStats::MergeFileStats(const DuckLakeDataFile &file,
                                        const map<FieldIndex, DuckLakeColumnStats> &column_stats) {
	record_count += file.AddedRowCount();
	next_row_id += file.AddedRowCount();
	table_size_bytes += file.file_size_bytes;
	for (auto &entry : column_stats) {
		MergeStats(entry.first, entry.second);
	}
}

void DuckLakeColumnStats::SetValidity(BaseStatistics &stats) const {
	stats.Set(StatsInfo::CAN_HAVE_NULL_AND_VALID_VALUES);
	if (has_null_count && null_count == 0) {
		stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
	}
	if (has_null_count && has_num_values && null_count == num_values) {
		stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
	}
}

unique_ptr<BaseStatistics> DuckLakeColumnStats::CreateNumericStats() const {
	if (!has_min && !has_max) {
		return NumericStats::CreateUnknown(type).ToUnique();
	}
	// a missing bound leaves its side of the range unknown
	auto stats = NumericStats::CreateUnknown(type);
	if (has_min) {
		auto min_value = TryCastStatsBound(min, type);
		if (!min_value) {
			return nullptr;
		}
		NumericStats::SetMin(stats, *min_value);
	}
	if (has_max) {
		auto max_value = TryCastStatsBound(max, type);
		if (!max_value) {
			return nullptr;
		}
		NumericStats::SetMax(stats, *max_value);
	}
	SetValidity(stats);
	return stats.ToUnique();
}

unique_ptr<BaseStatistics> DuckLakeColumnStats::CreateVariantStats() const {
	if (!extra_stats) {
		throw InternalException("Variant DuckLakeColumnStats without extra_stats?");
	}
	auto &variant_stats = extra_stats->Cast<DuckLakeColumnVariantStats>();
	return variant_stats.ToStats();
}

unique_ptr<BaseStatistics> DuckLakeColumnStats::CreateGeometryStats() const {
	if (!extra_stats) {
		throw InternalException("Geometry DuckLakeColumnStats without extra_stats?");
	}
	if (ExtraStatsUnknown()) {
		return GeometryStats::CreateUnknown(type).ToUnique();
	}
	auto &geometry_stats = extra_stats->Cast<DuckLakeColumnGeoStats>();
	auto stats = geometry_stats.ToStats();
	SetValidity(*stats);
	return stats;
}

unique_ptr<BaseStatistics> DuckLakeColumnStats::CreateStringStats() const {
	auto stats = StringStats::CreateUnknown(type);
	if (!BoundsAreTrusted(type)) {
		SetValidity(stats);
		return stats.ToUnique();
	}
	if (has_min) {
		StringStats::SetMin(stats, string_t(min),
		                    EffectiveMinIsExact() ? StringStatsType::EXACT_STATS : StringStatsType::TRUNCATED_STATS);
	}
	if (has_max) {
		StringStats::SetMax(stats, string_t(max),
		                    EffectiveMaxIsExact() ? StringStatsType::EXACT_STATS : StringStatsType::TRUNCATED_STATS);
	}
	SetValidity(stats);
	return stats.ToUnique();
}

bool DuckLakeColumnStats::BoundsAreTrusted(const LogicalType &type) {
	// older versions changed columns of any type to JSON and kept the bounds of the old type for its files
	return !type.IsJSONType();
}

bool DuckLakeColumnStats::StatsFromBounds(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::UUID:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::VARCHAR:
		return true;
	default:
		return false;
	}
}

unique_ptr<BaseStatistics> DuckLakeColumnStats::ToStats() const {
	switch (type.id()) {
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE: {
		if (!has_contains_nan) {
			// we only create stats if we know whether there are NaN values
			auto stats = NumericStats::CreateUnknown(type);
			SetValidity(stats);
			return stats.ToUnique();
		}
		if (!contains_nan) {
			return CreateNumericStats();
		}
		// NaN is greater than every other value, so it is the max
		auto stats = has_min ? CreateNumericStats() : NumericStats::CreateUnknown(type).ToUnique();
		if (stats) {
			NumericStats::SetMax(*stats, Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()).DefaultCastAs(type));
			SetValidity(*stats);
		}
		return stats;
	}
	case LogicalTypeId::VARCHAR:
		return CreateStringStats();
	case LogicalTypeId::GEOMETRY:
		return CreateGeometryStats();
	case LogicalTypeId::VARIANT:
		return CreateVariantStats();
	case LogicalTypeId::SQLNULL: {
		auto stats = BaseStatistics::CreateEmpty(type);
		if (!has_null_count || null_count > 0) {
			stats.SetHasNullFast();
		}
		return stats.ToUnique();
	}
	default:
		return StatsFromBounds(type) ? CreateNumericStats() : nullptr;
	}
}

} // namespace duckdb
