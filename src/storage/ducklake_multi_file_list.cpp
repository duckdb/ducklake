#include "common/ducklake_util.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_inlined_data_reader.hpp"
#include "storage/ducklake_metadata_manager.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

DuckLakeMultiFileList::DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info,
                                             vector<DuckLakeDataFile> transaction_local_files_p,
                                             shared_ptr<DuckLakeInlinedData> transaction_local_data_p,
                                             unique_ptr<FilterPushdownInfo> filter_info_p)
    : read_info(read_info), read_file_list(false), transaction_local_files(std::move(transaction_local_files_p)),
      transaction_local_data(std::move(transaction_local_data_p)), filter_info(std::move(filter_info_p)) {
}

DuckLakeMultiFileList::DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info,
                                             vector<DuckLakeFileListEntry> files_to_scan)
    : read_info(read_info), files(std::move(files_to_scan)), read_file_list(true) {
}

static DuckLakeFileListEntry InlinedDataEntry(const DuckLakeInlinedTableInfo &inlined_table) {
	DuckLakeFileListEntry file_entry;
	file_entry.file.path = inlined_table.table_name.GetIdentifierName();
	file_entry.row_id_start = 0;
	file_entry.data_type = DuckLakeDataType::INLINED_DATA;
	return file_entry;
}

DuckLakeMultiFileList::DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info,
                                             const DuckLakeInlinedTableInfo &inlined_table)
    : read_info(read_info), read_file_list(true) {
	files.push_back(InlinedDataEntry(inlined_table));
	inlined_data_tables.push_back(inlined_table);
}

unique_ptr<DuckLakeFilterNode>
DuckLakeMultiFileList::GetFieldFilterNode(const Expression &expr, const Expression &subject, column_t column_id) const {
	if (IsVirtualColumn(column_id)) {
		return nullptr;
	}
	vector<StructExtractPathEntry> path;
	auto &root = PeelStructExtractPath(subject, path);
	if (!ExpressionFilter::IsSimpleFilterColumnRef(root)) {
		return nullptr;
	}
	optional_ptr<const DuckLakeFieldId> field_id = read_info.table.GetFieldId(PhysicalIndex(column_id));
	for (auto &entry : path) {
		if (entry.child_name.empty()) {
			// LCOV_EXCL_START
			return nullptr;
			// LCOV_EXCL_STOP
		}
		field_id = field_id->GetChildByName(entry.child_name);
		if (!field_id) {
			// LCOV_EXCL_START
			return nullptr;
			// LCOV_EXCL_STOP
		}
	}
	// stats for a nested field are stored against that field, not against the column that contains it
	auto rewritten =
	    ExpressionIterator::ReplaceExpression(expr, subject, BoundReferenceExpression(field_id->Type(), 0U));
	return make_uniq<DuckLakeFilterNode>(ColumnFilterInfo(field_id->GetFieldIndex().index, field_id->Type(),
	                                                      make_uniq<ExpressionFilter>(std::move(rewritten))));
}

unique_ptr<DuckLakeFilterNode> DuckLakeMultiFileList::GetColumnFilterNode(column_t column_id, const Expression &expr,
                                                                          const LogicalType &column_type) const {
	auto subject = DuckLakeUtil::GetFilterSubject(expr);
	if (subject) {
		if (!DuckLakeUtil::IsStructExtract(*subject)) {
			return make_uniq<DuckLakeFilterNode>(
			    ColumnFilterInfo(read_info.table.GetFieldId(PhysicalIndex(column_id)).GetFieldIndex().index,
			                     column_type, make_uniq<ExpressionFilter>(expr.Copy())));
		}
		return GetFieldFilterNode(expr, *subject, column_id);
	}
	// a conjunction may constrain several nested fields of the same column, each with their own stats
	if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
		return nullptr;
	}
	auto result = make_uniq<DuckLakeFilterNode>(DuckLakeFilterNodeType::CONJUNCTION_AND);
	for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
		auto node = GetColumnFilterNode(column_id, *child, column_type);
		if (node) {
			result->children.push_back(std::move(node));
		}
	}
	if (result->children.empty()) {
		return nullptr;
	}
	return std::move(result);
}

unique_ptr<DuckLakeFilterNode> DuckLakeMultiFileList::GetFilterNode(column_t column_id,
                                                                    unique_ptr<TableFilter> filter) const {
	if (IsVirtualColumn(column_id)) {
		return nullptr;
	}
	auto column_index = PhysicalIndex(column_id);
	// Get the column type from the table schema, not from the scan types array
	const auto &column_type = read_info.column_types[column_index.index];
	auto expr_filter = ExpressionFilter::FromTableFilter(*filter, column_type);
	if (!expr_filter->expr) {
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
	return GetColumnFilterNode(column_id, *expr_filter->expr, column_type);
}

unique_ptr<DuckLakeFilterNode> DuckLakeMultiFileList::GetExpressionFilterNode(MultiFilePushdownInfo &info,
                                                                              const Expression &expr) const {
	auto subject = DuckLakeUtil::GetFilterSubject(expr);
	if (!subject) {
		return nullptr;
	}
	// the reference underneath identifies the column, in the same projection space the filter set uses
	vector<StructExtractPathEntry> path;
	auto &root = PeelStructExtractPath(*subject, path);
	if (root.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &binding = root.Cast<BoundColumnRefExpression>().Binding();
	if (binding.table_index != info.table_index) {
		// a reference to a different table tells us nothing about this one
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
	auto projection_index = binding.column_index;
	if (projection_index >= info.column_ids.size()) {
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
	return GetFieldFilterNode(expr, *subject, info.column_ids[projection_index]);
}

void DuckLakeMultiFileList::AddFilterToPushdownInfo(FilterPushdownInfo &pushdown_info, column_t column_id,
                                                    unique_ptr<TableFilter> filter) const {
	auto node = GetFilterNode(column_id, std::move(filter));
	if (node) {
		AddFilterNodeToPushdownInfo(pushdown_info, *node);
	}
}

void DuckLakeMultiFileList::AddFilterNodeToPushdownInfo(FilterPushdownInfo &pushdown_info,
                                                        DuckLakeFilterNode &node) const {
	if (node.type == DuckLakeFilterNodeType::CONJUNCTION_AND) {
		// every conjunct has to hold, so each can be filtered on separately
		for (auto &child : node.children) {
			AddFilterNodeToPushdownInfo(pushdown_info, *child);
		}
		return;
	}
	if (node.type != DuckLakeFilterNodeType::COLUMN_FILTER) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	auto &column_filter = *node.column_filter;
	auto entry = pushdown_info.column_filters.find(column_filter.column_field_index);
	if (entry == pushdown_info.column_filters.end()) {
		pushdown_info.column_filters.emplace(column_filter.column_field_index, std::move(column_filter));
		return;
	}
	auto &existing_filter = entry->second.table_filter;
	existing_filter = make_uniq<ExpressionFilter>(DuckLakeUtil::MergeFilterExpressions(
	    std::move(existing_filter->expr), std::move(column_filter.table_filter->expr)));
}

unique_ptr<MultiFileList>
DuckLakeMultiFileList::DynamicFilterPushdown(MultiFileDynamicPushdownInfo &dynamic_pushdown_info) const {
	auto &options = dynamic_pushdown_info.options;
	auto &names = dynamic_pushdown_info.column_names;
	auto &types = dynamic_pushdown_info.column_types;
	auto &column_ids = dynamic_pushdown_info.column_ids;
	auto &context = dynamic_pushdown_info.context;
	auto &filters = dynamic_pushdown_info.filters;

	if (!SupportsFilterPushdown() || !filters.HasFilters()) {
		return nullptr;
	}

	// the filter set carries the static filters over, so the per-column filters are rebuilt from it - but a
	// TableFilterSet cannot round-trip a tree, so those have to be carried over by hand
	auto pushdown_info = make_uniq<FilterPushdownInfo>();
	if (filter_info) {
		for (const auto &tree : filter_info->filter_trees) {
			pushdown_info->filter_trees.push_back(tree.Copy());
		}
	}

	for (auto &entry : filters.ColumnFilters()) {
		auto column_id = column_ids[entry.GetIndex().GetIndex()];
		AddFilterToPushdownInfo(
		    *pushdown_info, column_id,
		    ExpressionFilter::GetExpressionFilter(entry.Filter(), "DuckLakeMultiFileList::DynamicFilterPushdown")
		        .Copy());
	}

	if (pushdown_info->Empty()) {
		// no pushdown possible
		return nullptr;
	}

	return make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                        std::move(pushdown_info));
}

template <class FUNC>
static void VisitFilterTreeLeaves(const DuckLakeFilterNode &node, FUNC &&visit) {
	if (node.type == DuckLakeFilterNodeType::COLUMN_FILTER) {
		visit(node);
		return;
	}
	for (const auto &child : node.children) {
		VisitFilterTreeLeaves(*child, visit);
	}
}

bool DuckLakeMultiFileList::FilterTreeState::VisitNode() {
	if (exhausted) {
		return false;
	}
	if (++visited_nodes > MAX_VISITED_NODES) {
		exhausted = true;
		return false;
	}
	return true;
}

bool DuckLakeMultiFileList::FilterTreeState::AddLeaves(const DuckLakeFilterNode &node) {
	if (exhausted) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	VisitFilterTreeLeaves(node, [&](const DuckLakeFilterNode &) { leaves++; });
	if (leaves > MAX_LEAVES) {
		exhausted = true;
		return false;
	}
	return true;
}

//! Reduce an expression to per-column filters using the combiner, which also propagates equalities
unique_ptr<DuckLakeFilterNode> DuckLakeMultiFileList::CombineFilterNode(ClientContext &context,
                                                                        MultiFilePushdownInfo &info,
                                                                        const Expression &expr) const {
	FilterCombiner combiner(context);
	if (combiner.AddConjuncts(expr.Copy()) == FilterResult::UNSATISFIABLE) {
		return make_uniq<DuckLakeFilterNode>(DuckLakeFilterNodeType::MATCH_NONE);
	}
	vector<FilterPushdownResult> pushdown_results;
	TableFilterSet table_filter_set;
	combiner.GenerateTableScanFilters(table_filter_set, info.column_indexes, pushdown_results);
	table_filter_set.Finalize();
	if (combiner.HasFilters() || !table_filter_set.HasFilters()) {
		return nullptr;
	}
	auto result = make_uniq<DuckLakeFilterNode>(DuckLakeFilterNodeType::CONJUNCTION_AND);
	for (auto &entry : table_filter_set.ColumnFilters()) {
		auto node = GetFilterNode(info.column_ids[entry.GetIndex().GetIndex()], entry.TakeFilter());
		if (node) {
			result->children.push_back(std::move(node));
		}
	}
	if (result->children.empty()) {
		return nullptr;
	}
	return std::move(result);
}

unique_ptr<DuckLakeFilterNode> DuckLakeMultiFileList::BuildFilterTree(ClientContext &context,
                                                                      MultiFilePushdownInfo &info,
                                                                      const Expression &expr,
                                                                      FilterTreeState &state) const {
	if (!state.VisitNode()) {
		return nullptr;
	}

	const bool is_or = expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR;
	if (!is_or) {
		// the combiner sees all conjuncts at once, so let it try before splitting them up
		auto node = CombineFilterNode(context, info, expr);
		if (node) {
			return state.AddLeaves(*node) ? std::move(node) : nullptr;
		}
	}

	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		auto result = make_uniq<DuckLakeFilterNode>(is_or ? DuckLakeFilterNodeType::CONJUNCTION_OR
		                                                  : DuckLakeFilterNodeType::CONJUNCTION_AND);
		bool complete = true;
		for (auto &child : conjunction.GetChildren()) {
			auto node = BuildFilterTree(context, info, *child, state);
			if (!node) {
				// a branch we cannot express prunes nothing, so the whole disjunction prunes nothing
				if (is_or) {
					complete = false;
					break;
				}
				continue;
			}
			if (node->type == DuckLakeFilterNodeType::MATCH_NONE) {
				// a branch that matches nothing drops out of a disjunction and decides a conjunction
				if (is_or) {
					continue;
				}
				return node;
			}
			result->children.push_back(std::move(node));
		}
		if (complete && result->children.empty() && is_or) {
			// every branch matched nothing
			return make_uniq<DuckLakeFilterNode>(DuckLakeFilterNodeType::MATCH_NONE);
		}
		if (complete && !result->children.empty()) {
			return std::move(result);
		}
	}

	if (state.exhausted) {
		// no point trying the fallbacks, they can only add leaves we have no budget for
		return nullptr;
	}
	if (is_or) {
		// the branches did not work out - the combiner may still express the disjunction on a single column
		auto node = CombineFilterNode(context, info, expr);
		if (node) {
			// LCOV_EXCL_START
			return state.AddLeaves(*node) ? std::move(node) : nullptr;
			// LCOV_EXCL_STOP
		}
	}
	// the combiner only expresses a subset of what we can evaluate against column stats
	auto node = GetExpressionFilterNode(info, expr);
	if (!node) {
		return nullptr;
	}
	return state.AddLeaves(*node) ? std::move(node) : nullptr;
}

unique_ptr<MultiFileList> DuckLakeMultiFileList::ComplexFilterPushdown(ClientContext &context,
                                                                       const MultiFileOptions &options,
                                                                       MultiFilePushdownInfo &info,
                                                                       vector<unique_ptr<Expression>> &filters) const {
	if (!SupportsFilterPushdown() || filters.empty()) {
		return nullptr;
	}

	FilterCombiner combiner(context);
	for (auto &filter : filters) {
		combiner.AddFilter(filter->Copy());
	}
	vector<FilterPushdownResult> pushdown_results;
	TableFilterSet table_filter_set;
	combiner.GenerateTableScanFilters(table_filter_set, info.column_indexes, pushdown_results);
	table_filter_set.Finalize();

	auto pushdown_info = filter_info ? filter_info->Copy() : make_uniq<FilterPushdownInfo>();

	for (auto &entry : table_filter_set.ColumnFilters()) {
		auto column_id = info.column_ids[entry.GetIndex().GetIndex()];
		AddFilterToPushdownInfo(*pushdown_info, column_id, entry.TakeFilter());
	}

	// a disjunction cannot be reduced to per-column filters without losing the correlation between them
	for (auto &filter : filters) {
		if (filter->GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
			continue;
		}
		bool already_pushed = false;
		for (auto &tree : pushdown_info->filter_trees) {
			if (tree.source->Equals(*filter)) {
				already_pushed = true;
				break;
			}
		}
		if (already_pushed) {
			continue;
		}
		FilterTreeState state;
		auto root = BuildFilterTree(context, info, *filter, state);
		if (!root || state.exhausted) {
			// too big to express as a tree - the per-column filters still apply
			continue;
		}
		unordered_set<idx_t> columns;
		VisitFilterTreeLeaves(
		    *root, [&](const DuckLakeFilterNode &leaf) { columns.insert(leaf.column_filter->column_field_index); });
		if (columns.size() < 2 && CombineFilterNode(context, info, *filter)) {
			// the combiner reduced the whole disjunction to its one column, so it is already pushed down
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}
		DuckLakeFilterTree tree;
		tree.root = std::move(root);
		tree.source = filter->Copy();
		pushdown_info->filter_trees.push_back(std::move(tree));
	}

	if (pushdown_info->Empty()) {
		return nullptr;
	}

	return make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                        std::move(pushdown_info));
}

FileExpandResult DuckLakeMultiFileList::GetExpandResult() const {
	return FileExpandResult::MULTIPLE_FILES;
}

idx_t DuckLakeMultiFileList::GetTotalFileCount() const {
	return GetFiles().size();
}

unique_ptr<NodeStatistics> DuckLakeMultiFileList::GetCardinality(ClientContext &context) const {
	if (!read_info.CanUseGlobalStats()) {
		auto stats = read_info.table.GetTableStats(context);
		if (!stats || stats->record_count_unknown) {
			return nullptr;
		}
		return make_uniq<NodeStatistics>(stats->record_count);
	}
	auto &transaction = DuckLakeTransaction::Get(context, read_info.table.ParentCatalog());
	auto record_count = read_info.table.GetRecordCount(transaction);
	if (!record_count.IsValid()) {
		return nullptr;
	}
	idx_t cardinality = record_count.GetIndex();
	for (auto &file : transaction_local_files) {
		cardinality += file.AddedRowCount();
	}
	if (transaction_local_data) {
		cardinality += transaction_local_data->Count();
	}
	return make_uniq<NodeStatistics>(cardinality);
}

DuckLakeTableEntry &DuckLakeMultiFileList::GetTable() {
	return read_info.table;
}

OpenFileInfo DuckLakeMultiFileList::GetFile(idx_t i) const {
	auto &files = GetFiles();
	if (i >= files.size()) {
		return OpenFileInfo();
	}
	return GetFileInternal(i, files);
}

vector<OpenFileInfo> DuckLakeMultiFileList::GetAllFiles() const {
	auto &entries = GetFiles();
	vector<OpenFileInfo> result;
	result.reserve(entries.size());
	unordered_map<idx_t, Value> name_maps;
	for (idx_t i = 0; i < entries.size(); i++) {
		auto file = GetFileInternal(i, entries);
		if (entries[i].data_type == DuckLakeDataType::DATA_FILE) {
			AddScanMetadata(entries[i], *file.extended_info, name_maps);
		}
		result.push_back(std::move(file));
	}
	return result;
}

OpenFileInfo DuckLakeMultiFileList::GetFileInternal(idx_t i, const vector<DuckLakeFileListEntry> &entries) const {
	auto &file_entry = entries[i];
	auto &file = file_entry.file;
	OpenFileInfo result(file.path);
	auto extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	idx_t inlined_data_file_start = entries.size() - inlined_data_tables.size();
	if (transaction_local_data) {
		inlined_data_file_start--;
	}
	if (transaction_local_data && i + 1 == entries.size()) {
		// scanning transaction local data
		extended_info->options["transaction_local_data"] = Value::BOOLEAN(true);
		extended_info->options["inlined_data"] = Value::BOOLEAN(true);
		if (file_entry.row_id_start.IsValid()) {
			extended_info->options["row_id_start"] = Value::UBIGINT(file_entry.row_id_start.GetIndex());
		}
		extended_info->options["snapshot_id"] = Value(LogicalType::BIGINT);
		if (file_entry.mapping_id.IsValid()) {
			// LCOV_EXCL_START
			extended_info->options["mapping_id"] = Value::UBIGINT(file_entry.mapping_id.index);
			// LCOV_EXCL_STOP
		}
	} else if (i >= inlined_data_file_start) {
		// scanning inlined data
		auto inlined_data_index = i - inlined_data_file_start;
		auto &inlined_data_table = inlined_data_tables[inlined_data_index];
		extended_info->options["table_name"] = inlined_data_table.table_name;
		extended_info->options["inlined_data"] = Value::BOOLEAN(true);
		if (inlined_data_table.schema_version != DConstants::INVALID_INDEX) {
			extended_info->options["schema_version"] =
			    Value::BIGINT(NumericCast<int64_t>(inlined_data_table.schema_version));
		}
	} else {
		extended_info->options["file_size"] = Value::UBIGINT(file.file_size_bytes);
		if (file.footer_size.IsValid()) {
			extended_info->options["footer_size"] = Value::UBIGINT(file.footer_size.GetIndex());
		}
		if (file_entry.row_id_start.IsValid()) {
			extended_info->options["row_id_start"] = Value::UBIGINT(file_entry.row_id_start.GetIndex());
		}
		Value snapshot_id;
		if (file_entry.snapshot_id.IsValid()) {
			snapshot_id = Value::BIGINT(NumericCast<int64_t>(file_entry.snapshot_id.GetIndex()));
		} else {
			snapshot_id = Value(LogicalType::BIGINT);
		}
		extended_info->options["snapshot_id"] = std::move(snapshot_id);
		if (!file.encryption_key.empty()) {
			extended_info->options["encryption_key"] = Value::BLOB_RAW(file.encryption_key);
		}
		// files written by DuckLake are never modified, the path of an added file can hold another file later
		if (!file_entry.mapping_id.IsValid()) {
			extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
			// etag / last modified time can be set to dummy values
			extended_info->options["etag"] = Value("");
			extended_info->options["last_modified"] = Value::TIMESTAMP(timestamp_t(0));
		}
		if (!file_entry.delete_file.path.empty() || !file_entry.inlined_file_deletions.empty()) {
			extended_info->options["has_deletes"] = Value::BOOLEAN(true);
		}
		if (file_entry.mapping_id.IsValid()) {
			extended_info->options["mapping_id"] = Value::UBIGINT(file_entry.mapping_id.index);
		}
	}
	result.extended_info = std::move(extended_info);
	return result;
}

static Value UBigIntListValue(const vector<idx_t> &entries) {
	vector<Value> values;
	for (auto entry : entries) {
		values.push_back(Value::UBIGINT(entry));
	}
	return Value::LIST(LogicalType::UBIGINT, std::move(values));
}

static Value ColumnStatsValue(const unordered_map<idx_t, DuckLakeFileColumnStats> &column_stats) {
	child_list_t<LogicalType> stats_type;
	stats_type.emplace_back("field_id", LogicalType::UBIGINT);
	stats_type.emplace_back("min", LogicalType::VARCHAR);
	stats_type.emplace_back("max", LogicalType::VARCHAR);
	stats_type.emplace_back("contains_nan", LogicalType::BOOLEAN);

	vector<idx_t> field_ids;
	for (auto &entry : column_stats) {
		field_ids.push_back(entry.first);
	}
	std::sort(field_ids.begin(), field_ids.end());
	vector<Value> values;
	for (auto field_id : field_ids) {
		auto &stats = column_stats.at(field_id);
		child_list_t<Value> children;
		children.emplace_back("field_id", Value::UBIGINT(field_id));
		children.emplace_back("min", stats.has_min ? Value(stats.min) : Value(LogicalType::VARCHAR));
		children.emplace_back("max", stats.has_max ? Value(stats.max) : Value(LogicalType::VARCHAR));
		children.emplace_back("contains_nan", stats.has_contains_nan ? Value::BOOLEAN(stats.contains_nan)
		                                                             : Value(LogicalType::BOOLEAN));
		values.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(LogicalType::STRUCT(std::move(stats_type)), std::move(values));
}

void DuckLakeMultiFileList::AddScanMetadata(const DuckLakeFileListEntry &file_entry,
                                            ExtendedOpenFileInfo &extended_info,
                                            unordered_map<idx_t, Value> &name_maps) const {
	auto &options = extended_info.options;
	// the options that change which rows of the file are visible
	vector<Value> required_options;
	auto &delete_file = file_entry.delete_file;
	if (!delete_file.path.empty()) {
		options["delete_file"] = Value(delete_file.path);
		options["delete_file_format"] = Value(DeleteFileFormatToString(delete_file.format));
		options["delete_file_size"] = Value::UBIGINT(delete_file.file_size_bytes);
		if (delete_file.footer_size.IsValid()) {
			options["delete_file_footer_size"] = Value::UBIGINT(delete_file.footer_size.GetIndex());
		}
		if (!delete_file.encryption_key.empty()) {
			options["delete_file_encryption_key"] = Value::BLOB_RAW(delete_file.encryption_key);
		}
		required_options.emplace_back("delete_file");
		auto delete_snapshot_filter = GetDeleteSnapshotFilter(file_entry, HasLocalDelete(file_entry));
		if (delete_snapshot_filter.IsValid()) {
			options["delete_snapshot_filter"] = Value::UBIGINT(delete_snapshot_filter.GetIndex());
			required_options.emplace_back("delete_snapshot_filter");
		}
	}
	if (!file_entry.inlined_file_deletions.empty()) {
		vector<idx_t> deleted_rows(file_entry.inlined_file_deletions.begin(), file_entry.inlined_file_deletions.end());
		options["inlined_file_deletions"] = UBigIntListValue(deleted_rows);
		required_options.emplace_back("inlined_file_deletions");
	}
	if (file_entry.snapshot_filter_max.IsValid()) {
		options["snapshot_filter_max"] = Value::UBIGINT(file_entry.snapshot_filter_max.GetIndex());
		required_options.emplace_back("snapshot_filter_max");
	}
	if (file_entry.snapshot_filter_min.IsValid()) {
		options["snapshot_filter_min"] = Value::UBIGINT(file_entry.snapshot_filter_min.GetIndex());
		required_options.emplace_back("snapshot_filter_min");
	}
	if (!file_entry.snapshot_filter_excluded.empty()) {
		options["snapshot_filter_excluded"] = UBigIntListValue(file_entry.snapshot_filter_excluded);
		required_options.emplace_back("snapshot_filter_excluded");
	}
	if (file_entry.mapping_id.IsValid()) {
		auto &name_map = name_maps[file_entry.mapping_id.index];
		if (name_map.IsNull()) {
			name_map = GetNameMap(file_entry.mapping_id);
		}
		options["name_map"] = name_map;
		required_options.emplace_back("mapping_id");
	}
	options["required_options"] = Value::LIST(LogicalType::VARCHAR, std::move(required_options));
	if (!file_entry.column_min_max.empty()) {
		// only skips files, so a reader does not have to use it
		options["column_stats"] = ColumnStatsValue(file_entry.column_min_max);
	}
}

Value DuckLakeMultiFileList::GetNameMap(MappingIndex mapping_id) const {
	child_list_t<LogicalType> column_type;
	column_type.emplace_back("column_id", LogicalType::UBIGINT);
	column_type.emplace_back("source_name", LogicalType::VARCHAR);
	column_type.emplace_back("target_field_id", LogicalType::UBIGINT);
	column_type.emplace_back("parent_column", LogicalType::UBIGINT);
	column_type.emplace_back("is_partition", LogicalType::BOOLEAN);

	auto transaction = read_info.GetTransaction();
	auto name_map = transaction->GetMappingById(mapping_id);
	vector<Value> columns;
	for (auto &column : name_map->FlattenColumns()) {
		child_list_t<Value> children;
		children.emplace_back("column_id", Value::UBIGINT(column.column_id));
		children.emplace_back("source_name", Value(column.source_name));
		children.emplace_back("target_field_id", Value::UBIGINT(column.target_field_id.index));
		children.emplace_back("parent_column", column.parent_column.IsValid()
		                                           ? Value::UBIGINT(column.parent_column.GetIndex())
		                                           : Value(LogicalType::UBIGINT));
		children.emplace_back("is_partition", Value::BOOLEAN(column.hive_partition));
		columns.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(LogicalType::STRUCT(std::move(column_type)), std::move(columns));
}

bool DuckLakeMultiFileList::HasLocalDelete(const DuckLakeFileListEntry &file_entry) const {
	auto transaction = read_info.GetTransaction();
	return read_info.include_local_changes && transaction &&
	       transaction->HasLocalDeleteForFile(read_info.table_id, file_entry.file.path);
}

optional_idx DuckLakeMultiFileList::GetDeleteSnapshotFilter(const DuckLakeFileListEntry &file_entry,
                                                            bool has_local_delete) const {
	if (read_info.scan_type == DuckLakeScanType::SCAN_INSERTIONS) {
		// only the deletes of the snapshot that inserted the rows
		return file_entry.snapshot_id.GetIndex();
	}
	if (has_local_delete) {
		// We only set snapshot filter if this file is not a current running transaction
		// OW, we are guaranteed to be on the latest valid snapshot
		return optional_idx();
	}
	auto &delete_bound = file_entry.delete_snapshot_filter_max;
	if (delete_bound.IsValid() && delete_bound.GetIndex() < read_info.snapshot.snapshot_id) {
		return delete_bound;
	}
	return read_info.snapshot.snapshot_id;
}

unique_ptr<MultiFileList> DuckLakeMultiFileList::Copy() const {
	unique_ptr<FilterPushdownInfo> filter_copy;
	if (filter_info) {
		filter_copy = filter_info->Copy();
	}

	auto result = make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                               std::move(filter_copy));
	result->files = GetFiles();
	result->has_projection = has_projection;
	result->projection = projection;
	result->read_file_list = read_file_list;
	result->delete_scans = delete_scans;
	result->inlined_data_tables = inlined_data_tables;
	return std::move(result);
}

const DuckLakeFileListEntry &DuckLakeMultiFileList::GetFileEntry(idx_t file_idx) const {
	auto &files = GetFiles();
	return files[file_idx];
}

static DuckLakeFileData GetFileData(const DuckLakeDataFile &file) {
	DuckLakeFileData result;
	result.path = file.file_name;
	result.encryption_key = file.encryption_key;
	result.file_size_bytes = file.file_size_bytes;
	result.footer_size = file.footer_size;
	return result;
}

DuckLakeFileData DuckLakeMultiFileList::GetDeleteData(const DuckLakeDataFile &file) {
	if (file.delete_files.empty()) {
		return DuckLakeFileData();
	}
	return GetDeleteData(file.delete_files.back());
}

DuckLakeFileData DuckLakeMultiFileList::GetDeleteData(const DuckLakeDeleteFile &delete_file) {
	DuckLakeFileData result;
	result.path = delete_file.file_name;
	result.encryption_key = delete_file.encryption_key;
	result.file_size_bytes = delete_file.file_size_bytes;
	result.footer_size = delete_file.footer_size;
	result.format = delete_file.format;
	return result;
}

static void SetDeleteBeginSnapshot(DuckLakeFileListEntry &entry, optional_idx begin_snapshot) {
}

static void SetDeleteBeginSnapshot(DuckLakeFileListExtendedEntry &entry, optional_idx begin_snapshot) {
	entry.delete_file_begin_snapshot = begin_snapshot;
}

template <class ENTRY>
static void ApplyLocalFileChanges(DuckLakeTransaction &transaction, TableIndex table_id, vector<ENTRY> &entries) {
	if (transaction.HasDroppedFiles()) {
		entries.erase(std::remove_if(entries.begin(), entries.end(),
		                             [&](const ENTRY &entry) { return transaction.FileIsDropped(entry.file_id); }),
		              entries.end());
	}
	// if the transaction has any local deletes - apply them to the file list
	if (transaction.HasLocalDeletes(table_id)) {
		for (auto &file_entry : entries) {
			optional_idx begin_snapshot;
			if (transaction.GetLocalDeleteForFile(table_id, file_entry.file.path, file_entry.delete_file,
			                                      begin_snapshot)) {
				SetDeleteBeginSnapshot(file_entry, begin_snapshot);
			}
		}
	}
}

void DuckLakeMultiFileList::AddInlinedDataTables(DuckLakeTransaction &transaction) const {
	if (read_info.chain) {
		// the table entry lists the inlined data tables of the attached chain
		return;
	}
	inlined_data_tables =
	    read_info.table.GetInlinedDataTables(transaction, read_info.snapshot, read_info.include_local_changes);
	for (auto &table : inlined_data_tables) {
		files.push_back(InlinedDataEntry(table));
	}
}

vector<DuckLakeFileListExtendedEntry> DuckLakeMultiFileList::GetFilesExtended() const {
	lock_guard<mutex> l(file_lock);
	vector<DuckLakeFileListExtendedEntry> result;
	auto transaction_ref = read_info.GetTransaction();
	auto &transaction = *transaction_ref;
	if (!IsTransactionLocal(read_info.table_id)) {
		// not a transaction local table - read the file list from the metadata store
		auto &metadata_manager = transaction.GetMetadataManager();
		result = metadata_manager.GetExtendedFilesForTable(read_info.table, read_info.snapshot, filter_info.get(),
		                                                   GetProjection());
	}
	ApplyLocalFileChanges(transaction, read_info.table_id, result);
	idx_t transaction_row_start = DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START;
	for (auto &file : transaction_local_files) {
		DuckLakeFileListExtendedEntry file_entry;
		file_entry.row_count = file.row_count;
		file_entry.file = GetFileData(file);
		file_entry.delete_file = GetDeleteData(file);
		if (!file.delete_files.empty()) {
			file_entry.delete_file_begin_snapshot = file.delete_files.back().begin_snapshot;
		}
		file_entry.row_id_start = transaction_row_start;
		transaction_row_start += file.row_count;
		result.push_back(std::move(file_entry));
	}
	// the member inlined_data_tables pairs with files, so this listing leaves it as it is
	for (auto &table : read_info.table.GetInlinedDataTables(transaction, read_info.snapshot)) {
		DuckLakeFileListExtendedEntry file_entry;
		file_entry.file.path = table.table_name.GetIdentifierName();
		file_entry.row_count = 0;
		file_entry.row_id_start = 0;
		file_entry.data_type = DuckLakeDataType::INLINED_DATA;
		result.push_back(std::move(file_entry));
	}
	if (transaction_local_data) {
		// we have transaction local inlined data - create the dummy file entry
		DuckLakeFileListExtendedEntry file_entry;
		file_entry.file.path = DUCKLAKE_TRANSACTION_LOCAL_INLINED_FILENAME;
		file_entry.row_count = transaction_local_data->data->Count();
		file_entry.row_id_start = transaction_row_start;
		file_entry.data_type = DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA;
		result.push_back(std::move(file_entry));
	}
	transaction.VerifyAttachedBranchRow();
	return result;
}

void DuckLakeMultiFileList::ApplyLocalChanges(DuckLakeTransaction &transaction) const {
	ApplyLocalFileChanges(transaction, read_info.table_id, files);
	if (transaction.HasLocalInlinedFileDeletes(read_info.table_id)) {
		for (auto &file_entry : files) {
			if (file_entry.file_id.IsValid()) {
				transaction.GetLocalInlinedFileDeletesForFile(read_info.table_id, file_entry.file_id.index,
				                                              file_entry.inlined_file_deletions);
			}
		}
	}
}

void DuckLakeMultiFileList::SetScanColumns(const vector<MultiFileColumnDefinition> &global_columns,
                                           const vector<ColumnIndex> &column_ids) const {
	lock_guard<mutex> l(file_lock);
	scan_field_ids = make_uniq<unordered_set<int32_t>>();
	for (auto &column_id : column_ids) {
		auto index = column_id.GetPrimaryIndex();
		if (index == DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID) {
			scan_field_ids->insert(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID);
		}
		if (index >= global_columns.size()) {
			continue;
		}
		auto &identifier = global_columns[index].identifier;
		if (!identifier.IsNull() && identifier.type().id() == LogicalTypeId::INTEGER) {
			scan_field_ids->insert(IntegerValue::Get(identifier));
		}
	}
}

vector<DuckLakeFileListEntry> DuckLakeMultiFileList::ReadCommittedFiles(
    DuckLakeTransaction &transaction, identifier_map_t<shared_ptr<DuckLakeCommittedInlinedRows>> &inlined_rows) const {
	static constexpr idx_t MAX_ATTEMPTS = 10;
	auto &metadata_manager = transaction.GetMetadataManager();
	// a remote metadata manager reads the files and the inlined rows of the same snapshot
	if (!metadata_manager.CommitsEachStatement() || metadata_manager.IsRemote() || inlined_data_tables.empty()) {
		return metadata_manager.GetFilesForTable(read_info.table, read_info.snapshot, filter_info.get(),
		                                         read_info.include_local_changes, GetProjection());
	}
	// every query sees the latest commits, so the inlined rows are read first and again if a file was written since
	for (idx_t attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
		optional_idx next_file_id;
		inlined_rows.clear();
		if (attempt > 0) {
			// the flush can have dropped an inlined table it emptied
			inlined_data_tables =
			    read_info.table.GetInlinedDataTables(transaction, read_info.snapshot, read_info.include_local_changes);
		}
		for (auto &table : inlined_data_tables) {
			vector<MultiFileColumnDefinition> columns;
			// an invalid schema version reads the inlined data in the schema of the table at the snapshot
			auto schema_version =
			    table.schema_version == DConstants::INVALID_INDEX ? optional_idx() : optional_idx(table.schema_version);
			if (!DuckLakeMultiFileReader::GetInlinedTableColumns(read_info, schema_version, columns)) {
				continue;
			}
			if (scan_field_ids) {
				columns.erase(std::remove_if(columns.begin(), columns.end(),
				                             [&](const MultiFileColumnDefinition &col) {
					                             auto field_id = IntegerValue::Get(col.identifier);
					                             return field_id != MultiFileReader::ROW_ID_FIELD_ID &&
					                                    scan_field_ids->count(field_id) == 0;
				                             }),
				              columns.end());
			}
			inlined_rows[table.table_name] =
			    DuckLakeInlinedDataReader::ReadCommittedRows(read_info, table.table_name, columns, next_file_id);
		}
		auto result = metadata_manager.GetFilesForTable(read_info.table, read_info.snapshot, filter_info.get(),
		                                                read_info.include_local_changes, GetProjection());
		// without inlined rows a flush cannot move any of them, and a file of a branch is not one main wrote since
		bool written_since = next_file_id.IsValid() &&
		                     std::any_of(result.begin(), result.end(), [&](const DuckLakeFileListEntry &entry) {
			                     return entry.file_id.IsValid() && entry.snapshot_branch_id == 0 &&
			                            entry.file_id.index >= next_file_id.GetIndex();
		                     });
		if (!written_since) {
			return result;
		}
	}
	throw TransactionException("Transaction conflict - the inlined data of table %s kept moving to files while "
	                           "it was read",
	                           read_info.table.name);
}

void DuckLakeMultiFileList::GetFilesForTable() const {
	auto transaction_ref = read_info.GetTransaction();
	auto &transaction = *transaction_ref;
	identifier_map_t<shared_ptr<DuckLakeCommittedInlinedRows>> inlined_rows;
	// a remote catalog returns the inlined rows with the file list, so it reads the files first
	bool files_first = transaction.GetMetadataManager().IsRemote() && !IsTransactionLocal(read_info.table_id);
	if (files_first) {
		files = ReadCommittedFiles(transaction, inlined_rows);
	}
	inlined_data_tables =
	    read_info.table.GetInlinedDataTables(transaction, read_info.snapshot, read_info.include_local_changes);
	if (!files_first && !IsTransactionLocal(read_info.table_id)) {
		files = ReadCommittedFiles(transaction, inlined_rows);
	}
	if (read_info.include_local_changes) {
		ApplyLocalChanges(transaction);
	}
	idx_t transaction_row_start = DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START;
	for (auto &file : transaction_local_files) {
		DuckLakeFileListEntry file_entry;
		file_entry.file = GetFileData(file);
		file_entry.row_id_start = transaction_row_start;
		file_entry.delete_file = GetDeleteData(file);
		file_entry.mapping_id = file.mapping_id;
		transaction_row_start += file.row_count;
		files.emplace_back(std::move(file_entry));
	}
	for (auto &table : inlined_data_tables) {
		auto file_entry = InlinedDataEntry(table);
		auto rows = inlined_rows.find(table.table_name);
		if (rows != inlined_rows.end()) {
			file_entry.inlined_rows = rows->second;
		}
		files.push_back(std::move(file_entry));
	}
	if (transaction_local_data) {
		// we have transaction local inlined data - create the dummy file entry
		DuckLakeFileListEntry file_entry;
		file_entry.file.path = DUCKLAKE_TRANSACTION_LOCAL_INLINED_FILENAME;
		file_entry.row_id_start = transaction_row_start;
		file_entry.data_type = DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA;
		files.push_back(std::move(file_entry));
	}
}

void DuckLakeMultiFileList::GetTableChanges() const {
	if (IsTransactionLocal(read_info.table_id)) {
		throw InternalException("Cannot get changes between snapshots for transaction-local files");
	}
	auto transaction_ref = read_info.GetTransaction();
	auto &transaction = *transaction_ref;
	auto &metadata_manager = transaction.GetMetadataManager();
	if (read_info.scan_type == DuckLakeScanType::SCAN_INSERTIONS) {
		files = metadata_manager.GetTableInsertions(read_info.table, *read_info.start_snapshot, read_info.snapshot,
		                                            GetProjection(), read_info.chain.get());
	} else {
		delete_scans =
		    metadata_manager.GetTableDeletions(read_info.table, *read_info.start_snapshot, read_info.snapshot,
		                                       read_info.include_local_changes, GetProjection(), read_info.chain.get());
		for (auto &file : delete_scans) {
			DuckLakeFileListEntry file_entry;
			file_entry.file = file.file;
			file_entry.row_id_start = file.row_id_start;
			file_entry.snapshot_id = file.snapshot_id;
			file_entry.mapping_id = file.mapping_id;
			// the rows of an inherited partial file past the cap of its writer's segment were never visible
			file_entry.snapshot_filter_max = file.row_snapshot_max;
			files.emplace_back(std::move(file_entry));
		}
	}
	AddInlinedDataTables(transaction);
}

bool DuckLakeMultiFileList::CanUseGlobalStats() const {
	return read_info.CanUseGlobalStats();
}

bool DuckLakeMultiFileList::SupportsFilterPushdown() const {
	// a column retyped in this transaction keeps the stats written under its old type until commit
	return read_info.scan_type == DuckLakeScanType::SCAN_TABLE && !read_info.table.ChangedColumnType();
}

bool DuckLakeMultiFileList::IsDeleteScan() const {
	return read_info.scan_type == DuckLakeScanType::SCAN_DELETIONS;
}

const DuckLakeDeleteScanEntry &DuckLakeMultiFileList::GetDeleteScanEntry(idx_t file_idx) {
	return delete_scans[file_idx];
}

void DuckLakeMultiFileList::SetProjection(vector<DuckLakeProjectedColumn> columns) const {
	lock_guard<mutex> l(file_lock);
	if (read_file_list) {
		// the file list was read without the projection
		return;
	}
	has_projection = true;
	projection = std::move(columns);
}

const vector<DuckLakeFileListEntry> &DuckLakeMultiFileList::GetFiles() const {
	lock_guard<mutex> l(file_lock);
	if (!read_file_list) {
		// we have not read the file list yet - read it
		switch (read_info.scan_type) {
		case DuckLakeScanType::SCAN_TABLE:
			GetFilesForTable();
			break;
		case DuckLakeScanType::SCAN_INSERTIONS:
		case DuckLakeScanType::SCAN_DELETIONS:
			GetTableChanges();
			break;
		default:
			throw InternalException("Unknown DuckLake scan type");
		}
		read_info.GetTransaction()->VerifyAttachedBranchRow();
		read_file_list = true;
	}
	return files;
}

} // namespace duckdb
