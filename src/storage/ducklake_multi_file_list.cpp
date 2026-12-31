#include "common/ducklake_util.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_inlined_data_reader.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_catalog.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/optimizer/statistics_propagator.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

DuckLakeMultiFileList::DuckLakeMultiFileList(DuckLakeFunctionInfo &read_info,
                                             vector<DuckLakeDataFile> transaction_local_files_p,
                                             shared_ptr<DuckLakeInlinedData> transaction_local_data_p,
                                             unique_ptr<FilterPushdownInfo> filter_info_p,
                                             shared_ptr<DuckLakePlannedLists> planned_lists_p)
    : read_info(read_info), read_file_list(false), transaction_local_files(std::move(transaction_local_files_p)),
      transaction_local_data(std::move(transaction_local_data_p)), filter_info(std::move(filter_info_p)),
      planned_lists(std::move(planned_lists_p)) {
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

//! An optional filter prunes files like the filter it wraps, which can be optional as well
static const Expression &UnwrapOptionalFilter(const Expression &filter) {
	auto optional_child = ExpressionFilter::GetOptionalFilterChild(filter);
	return optional_child ? UnwrapOptionalFilter(*optional_child) : filter;
}

static void CollectConditions(const Expression &filter, vector<reference<const Expression>> &conditions) {
	if (filter.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
		conditions.push_back(filter);
		return;
	}
	for (auto &child : filter.Cast<BoundConjunctionExpression>().GetChildren()) {
		CollectConditions(*child, conditions);
	}
}

static unique_ptr<ExpressionFilter> CombineConditions(const vector<reference<const Expression>> &conditions) {
	vector<unique_ptr<Expression>> copies;
	for (auto &condition : conditions) {
		copies.push_back(condition.get().Copy());
	}
	return make_uniq<ExpressionFilter>(
	    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(copies)));
}

//! Whether no value of a list that the files were listed with fails a condition, which then prunes no more files.
//! DuckDB joins a long list of values, and the filter of that join is such a condition.
static bool PassesListedValues(const Expression &condition, const Expression &listed_condition) {
	if (!ExpressionFilter::IsNativeInFilter(listed_condition) ||
	    ExpressionFilter::ContainsInternalFunction(condition, DynamicFilterScalarFun::NAME)) {
		return false;
	}
	auto &children = listed_condition.Cast<BoundOperatorExpression>().GetChildren();
	return std::none_of(children.begin() + 1, children.end(), [&](const unique_ptr<Expression> &child) {
		auto stats = BaseStatistics::FromConstant(child->Cast<BoundConstantExpression>().GetValue());
		auto result = ExpressionFilter::CheckExpressionStatistics(condition, stats);
		return result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
		       result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
	});
}

//! The text of a condition on a column, without the aliases that a cast prints in place of its input
static string ConditionToString(const Expression &condition, const string &column_name) {
	ExpressionFilter filter(condition.Copy());
	ExpressionIterator::EnumerateExpression(filter.expr, [](Expression &child) { child.ClearAlias(); });
	return filter.ToString(column_name);
}

//! Whether two conditions read the same. DuckDB drops the overflow checks of arithmetic that cannot overflow, and the
//! expressions with and without them are not equal
static bool HasSameText(const Expression &left, const Expression &right) {
	return left.GetExpressionType() == right.GetExpressionType() &&
	       ConditionToString(left, string()) == ConditionToString(right, string());
}

//! The conditions of a column filter that the files were not listed with, null without any
static unique_ptr<ExpressionFilter> GetNewConditions(const FilterPushdownInfo &listed_filters,
                                                     const ColumnFilterInfo &column_filter) {
	vector<reference<const Expression>> listed_conditions;
	auto entry = listed_filters.column_filters.find(column_filter.column_field_index);
	if (entry != listed_filters.column_filters.end()) {
		CollectConditions(*entry->second.table_filter->expr, listed_conditions);
	}
	vector<reference<const Expression>> conditions;
	CollectConditions(*column_filter.table_filter->expr, conditions);
	vector<reference<const Expression>> new_conditions;
	for (auto &condition : conditions) {
		auto &new_condition = UnwrapOptionalFilter(condition);
		auto is_applied = [&](const Expression &listed) {
			auto &listed_condition = UnwrapOptionalFilter(listed);
			return new_condition.Equals(listed_condition) || PassesListedValues(new_condition, listed_condition) ||
			       HasSameText(new_condition, listed_condition);
		};
		// joins check their keys for NULL, which hardly prunes files
		if (condition.get().GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL &&
		    std::none_of(listed_conditions.begin(), listed_conditions.end(), is_applied)) {
			new_conditions.push_back(condition);
		}
	}
	return new_conditions.empty() ? nullptr : CombineConditions(new_conditions);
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
	if (filter_info && !read_info.GetTransaction()->FilesMayHaveChanged(read_info.table_id)) {
		FilterPushdownInfo new_filters;
		for (auto &entry : pushdown_info->column_filters) {
			auto new_conditions = GetNewConditions(*GetFilterInfo(), entry.second);
			if (new_conditions) {
				new_filters.column_filters.emplace(
				    entry.first, ColumnFilterInfo(entry.first, entry.second.column_type, std::move(new_conditions)));
			}
		}
		// a single file is not worth another query
		if (new_filters.Empty() || (read_file_list && GetInlinedDataFileStart() <= 1)) {
			return nullptr;
		}
		if (read_file_list) {
			return FilterFiles(new_filters, std::move(pushdown_info));
		}
	}

	return make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                        std::move(pushdown_info));
}

unique_ptr<MultiFileList> DuckLakeMultiFileList::FilterFiles(FilterPushdownInfo &new_filters,
                                                             unique_ptr<FilterPushdownInfo> pushdown_info) const {
	auto result = make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                               std::move(pushdown_info));
	result->files = read_info.GetTransaction()->GetMetadataManager().FilterFiles(read_info.table, read_info.snapshot,
	                                                                             new_filters, files);
	// the filters do not prune the inlined tables
	result->files.insert(result->files.end(), files.begin() + NumericCast<int64_t>(GetInlinedDataFileStart()),
	                     files.end());
	result->inlined_data_tables = inlined_data_tables;
	result->read_file_list = true;
	return std::move(result);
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

//! Whether a filter compares a column with a list of constants, which the combiner always pushes
static bool IsConstantList(const Expression &filter) {
	if (filter.GetExpressionType() != ExpressionType::COMPARE_IN) {
		return false;
	}
	auto &children = filter.Cast<BoundOperatorExpression>().GetChildren();
	return ExpressionFilter::IsSimpleFilterColumnRef(*children[0]) &&
	       std::all_of(children.begin() + 1, children.end(), [](const unique_ptr<Expression> &child) {
		       return child->GetExpressionType() == ExpressionType::VALUE_CONSTANT &&
		              !child->Cast<BoundConstantExpression>().GetValue().IsNull();
	       });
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

	// DuckDB also pushes the other filters on one column into the scan, which the statistics of a file can decide
	for (auto &filter : filters) {
		// a list can be long, so the combiner is not asked again whether it pushed it
		if (filter->IsVolatile() || IsConstantList(*filter) || CombineFilterNode(context, info, *filter)) {
			continue;
		}
		auto node = GetExpressionFilterNode(info, *filter);
		if (node) {
			AddFilterNodeToPushdownInfo(*pushdown_info, *node);
		}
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

	if (planned_row_count.IsValid() && pushdown_info->filter_trees.size() == filter_info->filter_trees.size()) {
		// DuckDB derives filters from a join after it has planned the scan, which prune the listed files when it starts
		auto result = Copy();
		auto &file_list = result->Cast<DuckLakeMultiFileList>();
		file_list.listed_filters = GetFilterInfo()->Copy();
		file_list.filter_info = std::move(pushdown_info);
		return result;
	}

	return make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                        std::move(pushdown_info), DuckLakePlannedLists::Get(context));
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
		return BoundCardinality(context, stats->record_count);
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
	return BoundCardinality(context, cardinality);
}

unique_ptr<NodeStatistics> DuckLakeMultiFileList::BoundCardinality(ClientContext &context, idx_t cardinality) const {
	PlanFiles(context, cardinality);
	if (!planned_row_count.IsValid()) {
		return make_uniq<NodeStatistics>(cardinality);
	}
	lock_guard<mutex> l(file_lock);
	auto is_added = [](const DuckLakeFileListEntry &file_entry) {
		return file_entry.mapping_id.IsValid();
	};
	if (std::any_of(files.begin(), files.end(), is_added)) {
		// the footer of an added file can count too few rows, and DuckDB takes a maximum as a proof
		return make_uniq<NodeStatistics>(cardinality);
	}
	return make_uniq<NodeStatistics>(cardinality, planned_row_count.GetIndex());
}

//! What the statistics of its column tell about a condition, as DuckDB checks it to remove filters
static FilterPropagateResult CheckCondition(ClientContext &context, const Expression &condition,
                                            const BaseStatistics &stats) {
	if (BoundComparisonExpression::IsComparison(condition)) {
		ExpressionType comparison_type;
		auto constant = ExpressionFilter::TryGetColumnConstantComparison(condition.Cast<BoundFunctionExpression>(),
		                                                                 comparison_type);
		if (constant) {
			return StatisticsPropagator::PropagateComparison(stats, BaseStatistics::FromConstant(constant->GetValue()),
			                                                 comparison_type);
		}
	}
	return ExpressionFilter::CheckExpressionStatistics(context, condition, stats);
}

//! Remove the filters that every row of a table passes, returns false if none is left or if no row passes one
static bool RemoveDecidedFilters(ClientContext &context, DuckLakeTableEntry &table, FilterPushdownInfo &filter_info) {
	auto &column_filters = filter_info.column_filters;
	for (auto entry = column_filters.begin(); entry != column_filters.end();) {
		auto stats = table.GetStatistics(context, *table.GetFieldId(FieldIndex(entry->first)));
		vector<reference<const Expression>> conditions;
		CollectConditions(*entry->second.table_filter->expr, conditions);
		// DuckDB can keep a condition that every row passes beside one that can raise an error
		bool is_decided = true;
		for (auto &condition : conditions) {
			auto result =
			    stats ? CheckCondition(context, condition, *stats) : FilterPropagateResult::NO_PRUNING_POSSIBLE;
			if (result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
			    result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
				return false;
			}
			is_decided = is_decided && result == FilterPropagateResult::FILTER_ALWAYS_TRUE;
		}
		entry = is_decided ? column_filters.erase(entry) : std::next(entry);
	}
	return !filter_info.Empty();
}

void DuckLakeMultiFileList::PlanFiles(ClientContext &context, idx_t cardinality) const {
	auto transaction_ref = read_info.GetTransaction();
	auto &transaction = *transaction_ref;
	if (planned || !planned_lists) {
		return;
	}
	planned = true;
	if (transaction.FilesMayHaveChanged(read_info.table_id)) {
		// the scan lists its files with the filters that it still has when it starts
		static constexpr idx_t MAX_FILES = 10;
		// the files of all tables are numbered together, so the next id bounds how many this one has
		shares_small_table = transaction.GetLatestSnapshot().next_file_id <= MAX_FILES &&
		                     transaction_local_files.size() <= MAX_FILES && cardinality <= DEFAULT_ROW_GROUP_SIZE;
		return;
	}
	if (CanUseGlobalStats() && !RemoveDecidedFilters(context, read_info.table, *filter_info)) {
		return;
	}
	filter_info->planned_lists = planned_lists.get();
	GetFiles();
	lock_guard<mutex> l(file_lock);
	filter_info->planned_lists = nullptr;
	auto has_no_count = [](const DuckLakeFileListEntry &file_entry) {
		return file_entry.data_type == DuckLakeDataType::DATA_FILE && !file_entry.file.row_count.IsValid();
	};
	if (std::any_of(files.begin(), files.end(), has_no_count)) {
		// the scan lists the files when it starts, the filter of a join can leave few of so many
		files.clear();
		read_file_list = false;
		return;
	}
	idx_t row_count = 0;
	if (!inlined_data_tables.empty()) {
		row_count = CanUseGlobalStats()
		                ? transaction.GetCatalog().GetStoredInlinedRowCount(transaction, read_info.table_id,
		                                                                    inlined_data_tables)
		                : transaction.GetMetadataManager().GetStoredInlinedRowCount(inlined_data_tables);
		if (row_count == 0) {
			// the scan does not query empty tables
			files.resize(files.size() - inlined_data_tables.size());
			inlined_data_tables.clear();
		}
	}
	auto can_skip = [&](const DuckLakeFileListEntry &file_entry) {
		return DuckLakeMultiFileReader::CanSkipFile(file_entry, *filter_info, context);
	};
	files.erase(std::remove_if(files.begin(), files.end(), can_skip), files.end());
	for (auto &file_entry : files) {
		if (file_entry.data_type == DuckLakeDataType::DATA_FILE) {
			row_count += file_entry.file.row_count.GetIndex();
		}
	}
	planned_row_count = row_count;
}

//! The text of a filter with the id of its field, which the "#" tells from a constant
static string FilterToString(const ColumnFilterInfo &column_filter) {
	return ConditionToString(*column_filter.table_filter->expr, "#" + to_string(column_filter.column_field_index));
}

static string FilterToString(const DuckLakeFilterNode &node) {
	if (node.type == DuckLakeFilterNodeType::COLUMN_FILTER) {
		return FilterToString(*node.column_filter);
	}
	auto separator = node.type == DuckLakeFilterNodeType::CONJUNCTION_OR ? " OR " : " AND ";
	auto child_to_string = [](const unique_ptr<DuckLakeFilterNode> &child) {
		return FilterToString(*child);
	};
	return "(" + StringUtil::Join(node.children, separator, child_to_string) + ")";
}

string DuckLakeMultiFileList::RegisterFileIdentity() const {
	if (!planned_lists) {
		return read_info.file_identity;
	}
	auto scan_filters = GetFilterInfo()->Copy();
	if (shares_small_table) {
		scan_filters->column_filters.clear();
	}
	vector<string> filters;
	// the scan skips files by the statistics that are listed with them, unless its plan has removed those files
	auto has_stats = [](const DuckLakeFileListEntry &file_entry) {
		return !file_entry.column_min_max.empty();
	};
	if (planned_row_count.IsValid() || (read_file_list && std::none_of(files.begin(), files.end(), has_stats))) {
		string file_ids = "files";
		auto file_count = GetInlinedDataFileStart();
		for (idx_t file_idx = 0; file_idx < file_count; file_idx++) {
			file_ids += " " + to_string(files[file_idx].file_id.index);
		}
		filters.push_back(std::move(file_ids));
	} else {
		for (auto &entry : scan_filters->column_filters) {
			filters.push_back(FilterToString(entry.second));
		}
	}
	for (auto &tree : scan_filters->filter_trees) {
		filters.push_back(FilterToString(*tree.root));
	}
	if (filters.empty()) {
		return string();
	}
	std::sort(filters.begin(), filters.end());
	auto identity = StringUtil::Format("%s %d %d %s", read_info.table.ParentCatalog().GetName().GetIdentifierName(),
	                                   read_info.table_id.index, read_info.snapshot.snapshot_id,
	                                   StringUtil::Join(filters, " AND "));
	planned_lists->AddFilters(identity, std::move(scan_filters));
	return identity;
}

DuckLakeTableEntry &DuckLakeMultiFileList::GetTable() {
	return read_info.table;
}

OpenFileInfo DuckLakeMultiFileList::GetFile(idx_t i) const {
	auto &files = GetFiles();
	if (i >= files.size()) {
		return OpenFileInfo();
	}
	auto &file_entry = files[i];
	auto &file = file_entry.file;
	OpenFileInfo result(file.path);
	auto extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	auto inlined_data_file_start = GetInlinedDataFileStart();
	if (transaction_local_data && i + 1 == files.size()) {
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
		if (files[i].row_id_start.IsValid()) {
			extended_info->options["row_id_start"] = Value::UBIGINT(files[i].row_id_start.GetIndex());
		}
		Value snapshot_id;
		if (files[i].snapshot_id.IsValid()) {
			snapshot_id = Value::BIGINT(NumericCast<int64_t>(files[i].snapshot_id.GetIndex()));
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
		if (!file_entry.delete_file.path.empty()) {
			extended_info->options["has_deletes"] = Value::BOOLEAN(true);
		}
		if (file_entry.mapping_id.IsValid()) {
			extended_info->options["mapping_id"] = Value::UBIGINT(file_entry.mapping_id.index);
		}
	}
	result.extended_info = std::move(extended_info);
	return result;
}

unique_ptr<MultiFileList> DuckLakeMultiFileList::Copy() const {
	unique_ptr<FilterPushdownInfo> filter_copy;
	if (filter_info) {
		filter_copy = filter_info->Copy();
	}

	auto result = make_uniq<DuckLakeMultiFileList>(read_info, transaction_local_files, transaction_local_data,
	                                               std::move(filter_copy), planned_lists);
	result->files = GetFiles();
	// DuckDB joins the copy with this scan by file, and only copies scans that it has not shared between joins
	shares_small_table = false;
	result->has_projection = has_projection;
	result->projection = projection;
	result->read_file_list = read_file_list;
	result->planned = planned;
	result->planned_row_count = planned_row_count;
	result->listed_filters = listed_filters ? listed_filters->Copy() : nullptr;
	result->delete_scans = delete_scans;
	result->inlined_data_tables = inlined_data_tables;
	return std::move(result);
}

const vector<DuckLakeInlinedTableInfo> &DuckLakeMultiFileList::GetInlinedDataTables() const {
	// the inlined tables are read with the files
	GetFiles();
	return inlined_data_tables;
}

idx_t DuckLakeMultiFileList::GetInlinedDataFileStart() const {
	// only the transaction local data comes after the inlined tables
	auto start = GetFiles().size() - inlined_data_tables.size();
	return transaction_local_data ? start - 1 : start;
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
		file_entry.registrar_branch_id = table.branch_id;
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

void DuckLakeMultiFileList::DropChangedFiles() const {
	lock_guard<mutex> l(file_lock);
	auto is_outdated =
	    planned_row_count.IsValid() && read_info.GetTransaction()->FilesMayHaveChanged(read_info.table_id);
	if (!is_outdated && !shares_small_table) {
		return;
	}
	// scans with other column filters can share the list, so the new one uses none of them
	filter_info->column_filters.clear();
	listed_filters.reset();
	files.clear();
	read_file_list = false;
	planned_row_count = optional_idx();
	// a scan that starts again, in a recursion, reads the same list
	shares_small_table = false;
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
			auto columns = DuckLakeMultiFileReader::GetInlinedTableColumns(read_info, table);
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
		// without inlined rows a flush cannot move any, main checks its own files and a branch every listed file
		bool on_branch = transaction.GetCatalog().OnBranch();
		bool written_since = next_file_id.IsValid() &&
		                     std::any_of(result.begin(), result.end(), [&](const DuckLakeFileListEntry &entry) {
			                     return entry.file_id.IsValid() && (on_branch || entry.snapshot_branch_id == 0) &&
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
			if (read_info.dated_by_earlier_files &&
			    file.snapshot_id.GetIndex() >= read_info.start_snapshot->snapshot_id) {
				// a delete file that began before the start dates its own rows of the scan
				file.dated_by_earlier_files = true;
			}
			DuckLakeFileListEntry file_entry;
			file_entry.file = file.file;
			file_entry.row_id_start = file.row_id_start;
			file_entry.snapshot_id = file.snapshot_id;
			file_entry.mapping_id = file.mapping_id;
			// the rows of an inherited partial file past the cap of its writer's segment were never visible
			file_entry.snapshot_filter_max = file.row_snapshot_max;
			files.emplace_back(std::move(file_entry));
		}
		DuckLakeMetadataManager::SetPreviousDeleteFiles(delete_scans);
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
