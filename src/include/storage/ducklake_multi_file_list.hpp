//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_multi_file_list.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {

//! The DuckLakeMultiFileList implements the MultiFileList API to allow injecting it into the regular DuckDB parquet
//! scan
class DuckLakeMultiFileList : public MultiFileList {
	static constexpr const char *DUCKLAKE_TRANSACTION_LOCAL_INLINED_FILENAME =
	    "__ducklake_inlined_transaction_local_data";

public:
	DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info, vector<DuckLakeDataFile> transaction_local_files,
	                      shared_ptr<DuckLakeInlinedData> transaction_local_data,
	                      unique_ptr<FilterPushdownInfo> filter_info = nullptr,
	                      shared_ptr<DuckLakePlannedLists> planned_lists = nullptr);
	DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info, vector<DuckLakeFileListEntry> files_to_scan);
	DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info, const DuckLakeInlinedTableInfo &inlined_table);

	unique_ptr<MultiFileList> DynamicFilterPushdown(MultiFileDynamicPushdownInfo &pushdown_info) const override;

	unique_ptr<MultiFileList> ComplexFilterPushdown(ClientContext &context, const MultiFileOptions &options,
	                                                MultiFilePushdownInfo &info,
	                                                vector<unique_ptr<Expression>> &filters) const override;

	FileExpandResult GetExpandResult() const override;
	idx_t GetTotalFileCount() const override;
	unique_ptr<NodeStatistics> GetCardinality(ClientContext &context) const override;
	DuckLakeTableEntry &GetTable();
	unique_ptr<MultiFileList> Copy() const override;
	vector<DuckLakeFileListExtendedEntry> GetFilesExtended() const;
	const vector<DuckLakeFileListEntry> &GetFiles() const;
	//! Sets the columns that the scan reads (field ids of top-level columns), before the file list is read: metadata
	//! managers that return the inlined rows with the file list only have to return these columns
	void SetProjection(vector<DuckLakeProjectedColumn> columns) const;
	const DuckLakeFileListEntry &GetFileEntry(idx_t file_idx) const;
	//! The committed inlined tables that the scan reads, in the order of their file entries
	const vector<DuckLakeInlinedTableInfo> &GetInlinedDataTables() const;
	//! The index of the file entry of the first committed inlined table
	idx_t GetInlinedDataFileStart() const;
	//! Set the columns a scan reads, before its file list is read
	void SetScanColumns(const vector<MultiFileColumnDefinition> &global_columns,
	                    const vector<ColumnIndex> &column_ids) const;
	//! Returns the same text for scans of a table that read the same files once their table filters are taken off, and
	//! keeps the filters of the scan under it for copies of the scan
	string RegisterFileIdentity() const;
	//! Drop the files of the plan if they can have changed since, or if joins can share the scan of a small table
	void DropChangedFiles() const;
	//! The filters that the files are listed with
	optional_ptr<const FilterPushdownInfo> GetFilterInfo() const {
		return listed_filters ? listed_filters.get() : filter_info.get();
	}

	bool CanUseGlobalStats() const;
	//! Whether filters can prune files by their stats
	bool SupportsFilterPushdown() const;
	bool IsDeleteScan() const;
	const DuckLakeDeleteScanEntry &GetDeleteScanEntry(idx_t file_idx);
	static DuckLakeFileData GetDeleteData(const DuckLakeDataFile &file);
	static DuckLakeFileData GetDeleteData(const DuckLakeDeleteFile &delete_file);

protected:
	//! Get the i-th expanded file
	OpenFileInfo GetFile(idx_t i) const override;

private:
	//! List the files of a filtered scan and count their rows, unless they can change before the scan starts
	void PlanFiles(ClientContext &context, idx_t cardinality) const;
	//! The statistics of a scan of a table with this many rows
	unique_ptr<NodeStatistics> BoundCardinality(ClientContext &context, idx_t cardinality) const;
	//! The list without the files that more filters rule out
	unique_ptr<MultiFileList> FilterFiles(FilterPushdownInfo &new_filters,
	                                      unique_ptr<FilterPushdownInfo> pushdown_info) const;
	void ApplyLocalChanges(DuckLakeTransaction &transaction) const;
	void GetFilesForTable() const;
	//! Read the committed files, and the committed inlined rows before them when each metadata query commits
	vector<DuckLakeFileListEntry>
	ReadCommittedFiles(DuckLakeTransaction &transaction,
	                   identifier_map_t<shared_ptr<DuckLakeCommittedInlinedRows>> &inlined_rows) const;
	//! Read the files of the insertions or deletions between the snapshots of the scan
	void GetTableChanges() const;
	//! The columns that the scan reads, null if they are not known
	optional_ptr<const vector<DuckLakeProjectedColumn>> GetProjection() const {
		return has_projection ? &projection : nullptr;
	}
	void AddInlinedDataTables(DuckLakeTransaction &transaction) const;
	void AddFilterToPushdownInfo(FilterPushdownInfo &pushdown_info, column_t column_id,
	                             unique_ptr<TableFilter> filter) const;
	//! Build the node for a table filter on one column - a leaf, or a conjunction of them when it
	//! constrains several nested fields. nullptr for virtual columns and subjects that have no stats.
	unique_ptr<DuckLakeFilterNode> GetFilterNode(column_t column_id, unique_ptr<TableFilter> filter) const;
	//! Build the node for a filter expression reading one table column, possibly several of its fields
	unique_ptr<DuckLakeFilterNode> GetColumnFilterNode(column_t column_id, const Expression &expr,
	                                                   const LogicalType &column_type) const;
	//! Record the leaves of a node as single-column filters
	void AddFilterNodeToPushdownInfo(FilterPushdownInfo &pushdown_info, DuckLakeFilterNode &node) const;
	//! Build a leaf node directly from an expression that constrains a single column
	unique_ptr<DuckLakeFilterNode> GetExpressionFilterNode(MultiFilePushdownInfo &info, const Expression &expr) const;
	//! Build a leaf node on the field that the subject of a filter reads, descending into nested fields
	unique_ptr<DuckLakeFilterNode> GetFieldFilterNode(const Expression &expr, const Expression &subject,
	                                                  column_t column_id) const;
	//! Reduce an expression to per-column filters using the FilterCombiner
	unique_ptr<DuckLakeFilterNode> CombineFilterNode(ClientContext &context, MultiFilePushdownInfo &info,
	                                                 const Expression &expr) const;
	//! Budgets for building one filter tree
	struct FilterTreeState {
		//! Bounds how much of the expression we walk - every step runs a FilterCombiner over it
		static constexpr idx_t MAX_VISITED_NODES = 64;
		//! Bounds what the generated query costs: one stats condition per leaf, all nested in one OR/AND
		//! chain. Separate from the walk, since one visit can yield a leaf per column. The leaves share
		//! the column's stats join, but planning the chain still grows superlinearly in its size.
		static constexpr idx_t MAX_LEAVES = 64;

		idx_t visited_nodes = 0;
		idx_t leaves = 0;
		//! Set when a budget runs out - the tree is then dropped rather than kept half-built
		bool exhausted = false;

		bool VisitNode();
		bool AddLeaves(const DuckLakeFilterNode &node);
	};
	//! Build a filter tree, or nullptr if nothing in the expression can be evaluated against column stats.
	//! A tree is not a promise that it prunes - that is decided when the SQL is generated.
	unique_ptr<DuckLakeFilterNode> BuildFilterTree(ClientContext &context, MultiFilePushdownInfo &info,
	                                               const Expression &expr, FilterTreeState &state) const;

private:
	mutable mutex file_lock;
	DuckLakeFunctionInfo &read_info;
	//! The set of files to read
	mutable vector<DuckLakeFileListEntry> files;
	mutable bool read_file_list;
	//! Whether the scan was planned, which lists its files unless they are too many or can change before it starts
	mutable bool planned = false;
	//! Whether joins with other filters can share the scan of a small table, which then reads all its files
	mutable bool shares_small_table = false;
	//! The rows that the metadata counts in the files and the inlined tables of a planned scan
	mutable optional_idx planned_row_count;
	//! The set of transaction-local files
	vector<DuckLakeDataFile> transaction_local_files;
	//! Inlined transaction-local data
	shared_ptr<DuckLakeInlinedData> transaction_local_data;
	//! Inlined data tables
	mutable vector<DuckLakeInlinedTableInfo> inlined_data_tables;
	//! The field ids a scan reads, set before its file list is read, with the snapshot id column under its own id
	mutable unique_ptr<unordered_set<int32_t>> scan_field_ids;
	//! The columns that the scan reads, if known when the file list is read
	mutable bool has_projection = false;
	mutable vector<DuckLakeProjectedColumn> projection;
	//! The set of delete scans, only used when scanning deleted tuples using ducklake_table_deletions
	mutable vector<DuckLakeDeleteScanEntry> delete_scans;
	//! Filter pushdown information
	unique_ptr<FilterPushdownInfo> filter_info;
	//! The filters that the files were listed with, if the scan has got more of them since
	mutable unique_ptr<FilterPushdownInfo> listed_filters;
	//! The lists of the connection that plans the scan, set with the filters
	shared_ptr<DuckLakePlannedLists> planned_lists;
};

} // namespace duckdb
