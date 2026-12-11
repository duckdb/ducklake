//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/function/table_function.hpp"
#include "common/ducklake_snapshot.hpp"
#include "common/index.hpp"

namespace duckdb {
class DuckLakeMultiFileList;
class DuckLakeTableEntry;
class DuckLakeTransaction;
class Serializer;
class Deserializer;
class TableFunctionCatalogEntry;

class DuckLakeFunctions {
public:
	//! Table Functions
	static TableFunction GetDuckLakeScanFunction(DatabaseInstance &instance);
	//! The parquet_scan entry, autoloading the parquet extension when allowed; null when it is not loaded
	static optional_ptr<TableFunctionCatalogEntry> TryGetParquetScan(DatabaseInstance &instance);
	//! The error for an operation that needs parquet_scan while the parquet extension is not loaded
	[[noreturn]] static void ThrowMissingParquet();

	static unique_ptr<FunctionData> BindDuckLakeScan(ClientContext &context, const TableFunction &function);
	static unique_ptr<FunctionData> BindDuckLakeScan(ClientContext &context, BoundTableFunction &function);
	//! Take late materialization off a scan of a branch whose metadata catalog commits each statement
	static void RestrictLateMaterialization(BaseTableFunction &function, DuckLakeTransaction &transaction);

	static CopyFunctionCatalogEntry &GetCopyFunction(ClientContext &context, const Identifier &name);
};

//! Serialize/Deserialize callbacks for DuckLakeScan (used by table macro Copy)
void DuckLakeScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                           const BoundTableFunction &function);
unique_ptr<FunctionData> DuckLakeScanDeserialize(Deserializer &deserializer, BoundTableFunction &function);

enum class DuckLakeScanType { SCAN_TABLE, SCAN_INSERTIONS, SCAN_DELETIONS, SCAN_FOR_FLUSH };

struct DuckLakeFunctionInfo : public TableFunctionInfo {
	DuckLakeFunctionInfo(DuckLakeTableEntry &table, DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);

	static shared_ptr<DuckLakeFunctionInfo> Create(DuckLakeTableEntry &table, DuckLakeTransaction &transaction,
	                                               DuckLakeSnapshot snapshot);

	DuckLakeTableEntry &table;
	weak_ptr<DuckLakeTransaction> transaction;
	Identifier table_name;
	vector<string> column_names;
	vector<LogicalType> column_types;
	DuckLakeSnapshot snapshot;
	TableIndex table_id;
	DuckLakeScanType scan_type = DuckLakeScanType::SCAN_TABLE;
	//! Start snapshot - only set for DuckLakeScanType::SCAN_INSERTIONS and DuckLakeScanType::SCAN_DELETIONS
	unique_ptr<DuckLakeSnapshot> start_snapshot;
	//! Sort order of the flushed file, only set for flush scans
	string flush_sort_order_sql;
	//! Whether the scan sees the uncommitted changes of its transaction, which an AT clause excludes
	bool include_local_changes = true;

	shared_ptr<DuckLakeTransaction> GetTransaction();
	bool CanUseGlobalStats();
};

} // namespace duckdb
