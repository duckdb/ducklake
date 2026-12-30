//===----------------------------------------------------------------------===//
//                         DuckDB
//
// rest/ducklake_rest_arrow_files.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {
class ClientContext;

//! The lists of files of a scan, as the Arrow tables that the REST API sends them as. Columns whose values are the
//! default are NULL
struct RESTArrowFiles {
	//! The tables files, insertions and deletions of a catalog at a branch end with the columns that only a branch has
	static string Write(ClientContext &context, const vector<DuckLakeFileListEntry> &files, bool branch_columns);
	static string Write(ClientContext &context, const vector<DuckLakeFileListExtendedEntry> &files);
	static string Write(ClientContext &context, const vector<DuckLakeDeleteScanEntry> &files, bool branch_columns);

	//! Reads the files of an Arrow IPC stream from a region of the data, the paths are mapped to the paths of the
	//! client
	static void Read(ClientContext &context, shared_ptr<const string> data, idx_t offset, idx_t size,
	                 vector<DuckLakeFileListEntry> &result, bool branch_columns);
	static void Read(ClientContext &context, shared_ptr<const string> data, idx_t offset, idx_t size,
	                 vector<DuckLakeFileListExtendedEntry> &result);
	static void Read(ClientContext &context, shared_ptr<const string> data, idx_t offset, idx_t size,
	                 vector<DuckLakeDeleteScanEntry> &result, bool branch_columns);
};

} // namespace duckdb
