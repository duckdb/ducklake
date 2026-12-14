//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_version.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

enum class DuckLakeVersion : uint8_t {
	UNSET = 0,
	V0_1 = 1,
	V0_2 = 2,
	V0_3_DEV1 = 3,
	V0_3 = 4,
	V0_4_DEV1 = 5,
	V0_4 = 6,
	V1_0 = 7,
	V1_1_DEV_1 = 8,
	V1_1 = 9,
	V2_0_DEV1 = 10
};

static constexpr DuckLakeVersion DUCKLAKE_LATEST_VERSION = DuckLakeVersion::V2_0_DEV1;

//! Whether the metadata schema has the 1.1 additions
inline bool SupportsV1_1Metadata(DuckLakeVersion version) {
	return version >= DuckLakeVersion::V1_1;
}
//! Whether the snapshot tables are keyed by branch and snapshot, the layout of 2.0
inline bool SupportsBranching(DuckLakeVersion version) {
	return version >= DuckLakeVersion::V2_0_DEV1;
}
//! Whether the file tables keep their visibility as events, the layout of 2.0
inline bool SupportsFileVisibilityEvents(DuckLakeVersion version) {
	return version >= DuckLakeVersion::V2_0_DEV1;
}
//! Whether the catalog rows keep their birth and end in companion tables, the layout of 2.0
inline bool SupportsRowVisibility(DuckLakeVersion version) {
	return version >= DuckLakeVersion::V2_0_DEV1;
}
//! Whether mapping_id is the primary key of the column mapping table, the layout of 2.0
inline bool SupportsColumnMappingKey(DuckLakeVersion version) {
	return version >= DuckLakeVersion::V2_0_DEV1;
}

DuckLakeVersion DuckLakeVersionFromString(const string &version_str);
//! The versions this build attaches without a migration, the releases and the version it writes
bool DuckLakeVersionIsSupported(DuckLakeVersion version);
DuckLakeVersion ParseWritableDuckLakeVersion(const string &version_str, const string &option_name);
string DuckLakeVersionToString(DuckLakeVersion version);
[[noreturn]] void ThrowUnsupportedByVersion(DuckLakeVersion version, const string &feature);

} // namespace duckdb
