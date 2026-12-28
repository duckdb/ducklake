//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/enums/access_mode.hpp"
#include "duckdb/common/enums/on_create_conflict.hpp"
#include "common/ducklake_encryption.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "common/index.hpp"

namespace duckdb {

using option_map_t = unordered_map<string, string>;

struct DuckLakeOptions {
	Identifier metadata_database;
	string metadata_path;
	Identifier metadata_schema;
	string data_path;
	bool override_data_path = false;
	AccessMode access_mode = AccessMode::AUTOMATIC;
	//! Whether the ATTACH names its access mode
	bool names_access_mode = false;
	//! The ATTACH with its options, those of a main database come from the configuration
	unique_ptr<AttachInfo> attach_info;
	OnCreateConflict on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	DuckLakeEncryption encryption = DuckLakeEncryption::AUTOMATIC;
	bool create_if_not_exists = true;
	bool automatic_migration = false;
	bool hide_metadata_catalog = true;
	//! Whether the ATTACH names no metadata catalog and takes the one of another DuckLake
	bool takes_metadata_catalog = false;
	unique_ptr<BoundAtClause> at_clause;
	case_insensitive_map_t<Value> metadata_parameters;
	option_map_t config_options;
	map<SchemaIndex, option_map_t> schema_options;
	map<TableIndex, option_map_t> table_options;
	idx_t busy_timeout = 5000;
	DuckLakeVersion ducklake_version = DuckLakeVersion::UNSET;
	//! The branch the catalog is attached at, empty for main
	string branch_name;
};

} // namespace duckdb
