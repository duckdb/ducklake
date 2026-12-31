#include "storage/ducklake_inline_data.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_stats.hpp"
#include "common/ducklake_types.hpp"

#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/parallel/pipeline_broadcast_exchange.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"
#include "duckdb/common/types/variant/parquet_variant_iterator.hpp"

namespace duckdb {

//! Counts the rows that a sort or window reads, so their number is known before it returns the first one
class DuckLakeCountRows : public PhysicalOperator {
public:
	DuckLakeCountRows(PhysicalPlan &physical_plan, PhysicalOperator &child, atomic<idx_t> &counted_rows)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.types, child.estimated_cardinality),
	      counted_rows(counted_rows) {
		children.push_back(child);
	}

	atomic<idx_t> &counted_rows;

public:
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override {
		counted_rows += input.size();
		chunk.Reference(input);
		return OperatorResultType::NEED_MORE_INPUT;
	}
	bool ParallelOperator() const override {
		return true;
	}
	string GetName() const override {
		return "DUCKLAKE_COUNT_ROWS";
	}
};

//! Counts the rows of each sort and window whose rows all reach the insert
static void CountRows(PhysicalPlanGenerator &planner, PhysicalOperator &plan, atomic<idx_t> &counted_rows) {
	switch (plan.type) {
	case PhysicalOperatorType::ORDER_BY:
	case PhysicalOperatorType::WINDOW:
		// both return every row, a window that is limited to the first rows of a partition has a filter above it
		plan.children[0] = planner.Make<DuckLakeCountRows>(plan.children[0].get(), counted_rows);
		break;
	case PhysicalOperatorType::PROJECTION:
	case PhysicalOperatorType::SECURE_VIEW:
	case PhysicalOperatorType::UNION:
		for (auto &child : plan.children) {
			CountRows(planner, child, counted_rows);
		}
		break;
	case PhysicalOperatorType::CTE:
		// the second child is the query that reads the CTE
		CountRows(planner, plan.children[1], counted_rows);
		break;
	default:
		if (dynamic_cast<DuckLakeVerifyNotNull *>(&plan)) {
			CountRows(planner, plan.children[0], counted_rows);
		}
	}
}

DuckLakeInlineData::DuckLakeInlineData(PhysicalPlan &physical_plan, PhysicalOperator &child, Catalog &catalog,
                                       idx_t inline_row_limit)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.types, child.estimated_cardinality),
      catalog(catalog), inline_row_limit(inline_row_limit) {
	children.push_back(child);
}

void DuckLakeInlineData::PreserveOrder(PhysicalPlanGenerator &planner) {
	preserve_order = true;
	CountRows(planner, children[0], counted_rows);
}

void DuckLakeInlineData::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	counted_rows = 0;
	PhysicalOperator::BuildPipelines(current, meta_pipeline);
}

enum class InlinePhase { INLINING_ROWS, EMITTING_PREVIOUSLY_INLINED_ROWS, PASS_THROUGH_ROWS };

class InlineDataState : public OperatorState {
public:
	InlinePhase phase = InlinePhase::INLINING_ROWS;
	unique_ptr<ColumnDataCollection> inlined_data;
	ColumnDataScanState emit_scan;
};

//! Whether a source reads a CTE while it is computed
static bool ReadsUnfinishedCTE(const PhysicalOperator &source) {
	if (source.type != PhysicalOperatorType::CTE_SCAN) {
		return false;
	}
	auto &cte_source = source.Cast<PhysicalColumnDataScan>().cte_source;
	if (!cte_source) {
		return false;
	}
	auto &consumer = cte_source->Cast<PhysicalCTEConsumerSource>();
	return consumer.exchange->GetConsumerMode(consumer.consumer_idx) == PipelineBroadcastExchangeConsumerMode::BUFFERED;
}

//! Whether the rows of the first source only stay in order if a single thread holds them back
static bool RequiresOneThread(const DuckLakeInlineData &op) {
	if (!op.preserve_order) {
		return false;
	}
	auto &source = op.GetSources()[0].get();
	if (ReadsUnfinishedCTE(source)) {
		// threads can share a batch, which the copy refuses once held back rows end up in it
		return true;
	}
	if (source.type == PhysicalOperatorType::WINDOW) {
		// the query did not ask for this order, so it must not cost a large insert its threads
		return dynamic_cast<const DuckLakeCountRows *>(&source.children[0].get()) != nullptr;
	}
	return source.SourceOrder() == OrderPreservationType::FIXED_ORDER;
}

class InlineDataGlobalState : public GlobalOperatorState {
public:
	explicit InlineDataGlobalState(const DuckLakeInlineData &op) : op(op), one_thread(RequiresOneThread(op)) {
	}

	idx_t MaxThreads(idx_t source_max_threads) override {
		lock_guard<mutex> guard(lock);
		// rows that are held back for inlining only keep their order on one thread
		bool holds_back_rows = !InliningStopped() || global_inlined_data;
		return one_thread && holds_back_rows ? 1 : source_max_threads;
	}

	InlinePhase AddRows(InlineDataState &state, idx_t new_rows, bool can_inline) {
		lock_guard<mutex> guard(lock);
		total_inlined_rows += new_rows;
		if (!can_inline) {
			inlining_stopped = true;
		}
		if (InliningStopped()) {
			TakeGlobalData(state);
			return InlinePhase::PASS_THROUGH_ROWS;
		}
		// we are still inlining rows
		return InlinePhase::INLINING_ROWS;
	}

	bool InliningStopped() const {
		return inlining_stopped || total_inlined_rows > op.inline_row_limit || op.counted_rows > op.inline_row_limit;
	}

	//! Puts the rows of threads and pipelines that finished earlier in front of the rows of this thread
	void TakeGlobalData(InlineDataState &state) {
		AddToCollection(std::move(state.inlined_data), global_inlined_data);
		state.inlined_data = std::move(global_inlined_data);
	}

	static void AddToCollection(unique_ptr<ColumnDataCollection> source, unique_ptr<ColumnDataCollection> &target) {
		if (!target) {
			target = std::move(source);
		} else if (source) {
			target->Append(*source);
		}
	}

	const DuckLakeInlineData &op;
	mutex lock;
	idx_t total_inlined_rows = 0;
	bool inlining_stopped = false;
	//! Whether the next pipeline needs a single thread for the order of rows that are held back
	bool one_thread;
	unique_ptr<ColumnDataCollection> global_inlined_data;
};

unique_ptr<OperatorState> DuckLakeInlineData::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<InlineDataState>();
}

unique_ptr<GlobalOperatorState> DuckLakeInlineData::GetGlobalOperatorState(ClientContext &context) const {
	return make_uniq<InlineDataGlobalState>(*this);
}

OperatorResultType DuckLakeInlineData::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                               GlobalOperatorState &gstate_p, OperatorState &state_p) const {
	auto &state = state_p.Cast<InlineDataState>();
	auto &gstate = gstate_p.Cast<InlineDataGlobalState>();
	if (state.phase == InlinePhase::PASS_THROUGH_ROWS) {
		// not inlining rows - forward the input directly
		chunk.Reference(input);
		return OperatorResultType::NEED_MORE_INPUT;
	}
	if (state.phase == InlinePhase::EMITTING_PREVIOUSLY_INLINED_ROWS) {
		// we are emitting previously inlined rows - this happens if we decided not to inline data after all
		state.inlined_data->Scan(state.emit_scan, chunk);
		if (chunk.size() == 0) {
			// finished emitting previously inlined rows - destroy them and pass through any subsequent rows
			state.inlined_data.reset();
			state.phase = InlinePhase::PASS_THROUGH_ROWS;
		}
		return OperatorResultType::HAVE_MORE_OUTPUT;
	}
	// we have a new batch of rows
	// add the count to the global count and check if we are still inlining rows
	auto &metadata_manager = DuckLakeTransaction::Get(context.client, catalog).GetMetadataManager();
	// a chunk over the limit is not inlined, so its values need no check
	bool can_inline = input.size() > inline_row_limit || metadata_manager.CanInlineValues(input);
	auto new_phase = gstate.AddRows(state, input.size(), can_inline);
	if (new_phase != InlinePhase::INLINING_ROWS) {
		if (state.inlined_data) {
			// start a scan
			state.inlined_data->InitializeScan(state.emit_scan);
			state.phase = InlinePhase::EMITTING_PREVIOUSLY_INLINED_ROWS;
		} else {
			// no inline data yet - immediately start emitting rows
			state.phase = InlinePhase::PASS_THROUGH_ROWS;
		}
		return OperatorResultType::HAVE_MORE_OUTPUT;
	}
	// we are inlining these rows - append to the local collection
	if (!state.inlined_data) {
		state.inlined_data = DuckLakeInlinedData::CreateCollection(context.client, types);
	}
	state.inlined_data->Append(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType DuckLakeInlineData::FinalExecute(ExecutionContext &context, DataChunk &chunk,
                                                            GlobalOperatorState &gstate_p,
                                                            OperatorState &state_p) const {
	auto &state = state_p.Cast<InlineDataState>();
	auto &gstate = gstate_p.Cast<InlineDataGlobalState>();
	if (state.phase == InlinePhase::EMITTING_PREVIOUSLY_INLINED_ROWS) {
		// emitting previously inlined rows
		state.inlined_data->Scan(state.emit_scan, chunk);
		if (chunk.size() != 0) {
			return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
		}
		// finished emitting previously inlined rows - we're done
		state.inlined_data.reset();
		return OperatorFinalizeResultType::FINISHED;
	}
	lock_guard<mutex> guard(gstate.lock);
	// the next child of a UNION ALL emits the rows that are held back here before its own
	gstate.one_thread = preserve_order;
	if (!state.inlined_data) {
		// no inlined data, we are done
		return OperatorFinalizeResultType::FINISHED;
	}
	// push the inlined data into the global inlined data
	if (gstate.InliningStopped()) {
		// we have changed our mind on inlining - we need to emit the rows again
		gstate.TakeGlobalData(state);
		state.inlined_data->InitializeScan(state.emit_scan);
		state.phase = InlinePhase::EMITTING_PREVIOUSLY_INLINED_ROWS;
		return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
	}
	InlineDataGlobalState::AddToCollection(std::move(state.inlined_data), gstate.global_inlined_data);
	return OperatorFinalizeResultType::FINISHED;
}

struct DuckLakeBaseColumnStats {
	explicit DuckLakeBaseColumnStats(FieldIndex field_id, const LogicalType &type) : field_id(field_id), stats(type) {
	}

	FieldIndex field_id;
	DuckLakeColumnStats stats;
	bool has_stats = false;
	vector<DuckLakeBaseColumnStats> children;
};

struct StatsNumericFallbackOperator {
	static bool SmallerThan(const LogicalType &type, string_t left, string_t right) {
		return StatsBoundLessThan(Value(left).DefaultCastAs(type), Value(right).DefaultCastAs(type));
	}
	static bool GreaterThan(const LogicalType &type, string_t left, string_t right) {
		return StatsBoundLessThan(Value(right).DefaultCastAs(type), Value(left).DefaultCastAs(type));
	}
	static string GetFinalStats(string_t input) {
		return input.GetString();
	}
};

struct StatsFallbackOperator {
	static bool SmallerThan(const LogicalType &type, string_t left, string_t right) {
		return left < right;
	}
	static bool GreaterThan(const LogicalType &type, string_t left, string_t right) {
		return left > right;
	}
	static string GetFinalStats(string_t input) {
		return input.GetString();
	}
};

struct StatsBlobOperator : public StatsFallbackOperator {
	static string GetFinalStats(string_t input) {
		return DuckLakeColumnStats::EncodeBlobBound(input);
	}
};

//! The statistics of values cast to strings, which OP orders
template <class OP>
static DuckLakeColumnStats StringUpdateStats(Vector &input_vec, const LogicalType &type, idx_t row_count) {
	UnifiedVectorFormat format;
	input_vec.ToUnifiedFormat(format);

	auto data = UnifiedVectorFormat::GetData<string_t>(format);
	auto &validity = format.validity;
	DuckLakeColumnStats result(type);
	result.any_valid = false;
	result.has_null_count = true;
	optional_idx min_idx;
	optional_idx max_idx;

	for (idx_t i = 0; i < row_count; i++) {
		auto idx = format.sel->get_index(i);
		if (!validity.RowIsValid(idx)) {
			result.null_count++;
			continue;
		}
		auto &val = data[idx];
		if (!min_idx.IsValid()) {
			min_idx = idx;
		} else if (OP::SmallerThan(type, val, data[min_idx.GetIndex()])) {
			min_idx = idx;
		}
		if (!max_idx.IsValid()) {
			max_idx = idx;
		} else if (OP::GreaterThan(type, val, data[max_idx.GetIndex()])) {
			max_idx = idx;
		}
		result.any_valid = true;
	}
	if (min_idx.IsValid()) {
		result.has_min = true;
		result.has_max = true;
		result.min = OP::GetFinalStats(data[min_idx.GetIndex()]);
		result.max = OP::GetFinalStats(data[max_idx.GetIndex()]);
		result.min_is_exact = true;
		result.max_is_exact = true;
	}
	return result;
}

template <class T>
static bool VectorContainsNaN(Vector &input_vec, idx_t row_count) {
	UnifiedVectorFormat fmt;
	input_vec.ToUnifiedFormat(fmt);
	auto data = UnifiedVectorFormat::GetData<T>(fmt);
	for (idx_t i = 0; i < row_count; i++) {
		auto idx = fmt.sel->get_index(i);
		if (fmt.validity.RowIsValid(idx) && Value::IsNan(data[idx])) {
			return true;
		}
	}
	return false;
}

//! Inlined rows are flushed to Parquet files, which cannot hold negative intervals
static void ThrowIfNegativeInterval(Vector &input_vec, idx_t row_count) {
	UnifiedVectorFormat fmt;
	input_vec.ToUnifiedFormat(fmt);
	auto data = UnifiedVectorFormat::GetData<interval_t>(fmt);
	for (idx_t i = 0; i < row_count; i++) {
		auto idx = fmt.sel->get_index(i);
		if (!fmt.validity.RowIsValid(idx)) {
			continue;
		}
		auto &interval = data[idx];
		if (interval.months < 0 || interval.days < 0 || interval.micros < 0) {
			throw InvalidInputException("Parquet files do not support negative intervals");
		}
	}
}

//! A VARIANT has no bounds, only its null count is collected
static DuckLakeColumnStats GetVariantStats(Vector &input_vec, idx_t row_count) {
	UnifiedVectorFormat format;
	input_vec.ToUnifiedFormat(format);
	DuckLakeColumnStats result(input_vec.GetType());
	result.any_valid = false;
	result.has_null_count = true;
	for (idx_t i = 0; i < row_count; i++) {
		if (format.validity.RowIsValid(format.sel->get_index(i))) {
			result.any_valid = true;
		} else {
			result.null_count++;
		}
	}
	return result;
}

static DuckLakeColumnStats GetVectorStats(Vector &input_vec, idx_t row_count) {
	auto &type = input_vec.GetType();
	if (type.id() == LogicalTypeId::VARIANT) {
		return GetVariantStats(input_vec, row_count);
	}
	if (type.id() == LogicalTypeId::BLOB) {
		return StringUpdateStats<StatsBlobOperator>(input_vec, type, row_count);
	}
	Vector str_vector(LogicalType::VARCHAR, row_count);
	VectorOperations::DefaultCast(input_vec, str_vector, row_count);
	// FIXME: we can be more efficient here by templating on other types (numerics...)
	DuckLakeColumnStats result(type);
	if (RequiresValueComparison(type)) {
		result = StringUpdateStats<StatsNumericFallbackOperator>(str_vector, type, row_count);
	} else {
		result = StringUpdateStats<StatsFallbackOperator>(str_vector, type, row_count);
	}
	if (type.id() == LogicalTypeId::FLOAT) {
		result.has_contains_nan = true;
		result.contains_nan = VectorContainsNaN<float>(input_vec, row_count);
	} else if (type.id() == LogicalTypeId::DOUBLE) {
		result.has_contains_nan = true;
		result.contains_nan = VectorContainsNaN<double>(input_vec, row_count);
	}
	return result;
}

static void UpdateStats(vector<DuckLakeBaseColumnStats> &stats, idx_t c, Vector &data, idx_t row_count,
                        const DuckLakeFieldId &field_id, const unordered_set<idx_t> &skipped_fields) {
	if (c >= stats.size()) {
		if (c != stats.size()) {
			throw InternalException("Column stats not accessed in order?");
		}
		stats.emplace_back(field_id.GetFieldIndex(), data.GetType());
	}
	auto &column_stats = stats[c];
	auto &type = data.GetType();
	if (DuckLakeTypes::IsNested(type)) {
		// nested - recurse into children
		switch (data.GetType().id()) {
		case LogicalTypeId::STRUCT: {
			auto &children = StructVector::GetEntries(data);
			for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
				UpdateStats(column_stats.children, child_idx, children[child_idx], row_count,
				            field_id.GetChildByIndex(child_idx), skipped_fields);
			}
			break;
		}
		case LogicalTypeId::LIST: {
			auto &child = ListVector::GetChildMutable(data);
			UpdateStats(column_stats.children, 0, child, ListVector::GetListSize(data), field_id.GetChildByIndex(0),
			            skipped_fields);
			break;
		}
		case LogicalTypeId::MAP: {
			auto &keys = MapVector::GetKeys(data);
			auto &values = MapVector::GetValues(data);
			auto map_size = ListVector::GetListSize(data);
			UpdateStats(column_stats.children, 0, keys, map_size, field_id.GetChildByIndex(0), skipped_fields);
			UpdateStats(column_stats.children, 1, values, map_size, field_id.GetChildByIndex(1), skipped_fields);
			break;
		}
		default:
			// CheckSupportedType rejects the other nested types before rows of them can be inlined
			throw InternalException("Inlined rows of unsupported nested type %s", type);
		}
		return;
	}
	if (type.id() == LogicalTypeId::INTERVAL) {
		ThrowIfNegativeInterval(data, row_count);
	}
	auto new_stats = GetVectorStats(data, row_count);
	if (skipped_fields.count(field_id.GetFieldIndex().index)) {
		new_stats.ClearBounds();
	}
	if (column_stats.has_stats) {
		column_stats.stats.MergeStats(new_stats);
	} else {
		column_stats.stats = std::move(new_stats);
		column_stats.has_stats = true;
	}
}

static void SetFinalStats(DuckLakeBaseColumnStats &stats, DuckLakeInlinedData &result) {
	if (stats.has_stats) {
		result.column_stats.insert(make_pair(stats.field_id, std::move(stats.stats)));
	}
	for (auto &child_stats : stats.children) {
		SetFinalStats(child_stats, result);
	}
}

static vector<DuckLakeBaseColumnStats> GetColumnStats(DuckLakeTableEntry &table, ColumnDataCollection &data,
                                                      idx_t column_count) {
	vector<DuckLakeBaseColumnStats> result;
	auto &field_data = table.GetFieldData();
	auto skipped_fields = table.GetSkippedStatsFields();
	for (auto &chunk : data.Chunks()) {
		for (idx_t c = 0; c < column_count; c++) {
			UpdateStats(result, c, chunk.data[c], chunk.size(), field_data.GetByRootIndex(PhysicalIndex(c)),
			            skipped_fields);
		}
	}
	return result;
}

void DuckLakeInlineData::RecomputeColumnStats(DuckLakeTableEntry &table, DuckLakeInlinedData &inlined_data) {
	auto &data = *inlined_data.data;
	inlined_data.column_stats.clear();
	for (auto &column_stats : GetColumnStats(table, data, data.ColumnCount())) {
		SetFinalStats(column_stats, inlined_data);
	}
	inlined_data.outdated_stats_table = nullptr;
}

//! Refuse VARIANT values that a data file cannot store, such as INTERVAL members, so they never get stuck inlined
static void VerifyParquetVariants(Vector &data, idx_t count) {
	auto &type = data.GetType();
	switch (type.id()) {
	case LogicalTypeId::VARIANT: {
		child_list_t<LogicalType> parquet_variant {{"metadata", LogicalType::BLOB}, {"value", LogicalType::BLOB}};
		Vector encoded(LogicalType::STRUCT(std::move(parquet_variant)), count);
		ParquetVariantConversion::ToParquetVariant(data, count, encoded);
		break;
	}
	case LogicalTypeId::STRUCT:
		for (auto &child : StructVector::GetEntries(data)) {
			VerifyParquetVariants(child, count);
		}
		break;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		VerifyParquetVariants(ListVector::GetChildMutable(data), ListVector::GetListSize(data));
		break;
	default:
		break;
	}
}

static void VerifyParquetVariants(ColumnDataCollection &data) {
	vector<column_t> variant_columns;
	for (idx_t c = 0; c < data.ColumnCount(); c++) {
		if (TypeVisitor::Contains(data.Types()[c], LogicalTypeId::VARIANT)) {
			variant_columns.push_back(c);
		}
	}
	if (variant_columns.empty()) {
		return;
	}
	for (auto &chunk : data.Chunks(variant_columns)) {
		for (auto &column : chunk.data) {
			VerifyParquetVariants(column, chunk.size());
		}
	}
}

OperatorFinalResultType DuckLakeInlineData::OperatorFinalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                             OperatorFinalizeInput &input) const {
	// push inlined data to transaction
	auto &gstate = input.global_state.Cast<InlineDataGlobalState>();
	if (!gstate.global_inlined_data) {
		// no inlined data, we are done
		return OperatorFinalResultType::FINISHED;
	}
	{
		auto mutable_insert = insert.get_mutable();
		lock_guard<mutex> lock(mutable_insert->lock);
		if (!mutable_insert->sink_state) {
			mutable_insert->sink_state = insert->GetGlobalSinkState(context);
		}
	}
	auto &insert_gstate = insert->sink_state->Cast<DuckLakeInsertGlobalState>();
	if (insert_gstate.total_insert_count != 0) {
		throw InternalException("Inlining rows but also inserting rows through a file");
	}
	auto &table = insert_gstate.table;
	auto result = make_uniq<DuckLakeInlinedData>();
	auto &inlined_data = *gstate.global_inlined_data;
	// set the insert count to the total number of inlined rows
	insert_gstate.total_insert_count = inlined_data.Count();

	// use physical column count for stats
	// If we are inlining from updates, we might have extra columns (e.g., row_id, partitions)
	auto physical_col_count = table.GetColumns().PhysicalColumnCount();

	// compute the column stats for the data
	auto new_stats = GetColumnStats(table, inlined_data, physical_col_count);
	// set the final stats and verify NOT NULL constraints
	auto not_null_fields = table.GetNotNullFields();
	for (idx_t c = 0; c < new_stats.size(); c++) {
		auto &column_stats = new_stats[c];
		SetFinalStats(column_stats, *result);

		if (column_stats.stats.null_count > 0) {
			auto column_name = table.GetColumn(LogicalIndex(c)).GetName();
			if (not_null_fields.count(column_name)) {
				table.ThrowNotNullViolation(column_name);
			}
		}
	}

	if (inlined_data.Types().size() > physical_col_count) {
		// If we have extra columns, we need to extract the physical columns
		vector<LogicalType> phys_types(inlined_data.Types().begin(), inlined_data.Types().begin() + physical_col_count);
		auto phys_data = DuckLakeInlinedData::CreateCollection(context, phys_types);
		ColumnDataAppendState append_state;
		phys_data->InitializeAppend(append_state);
		for (auto &chunk : inlined_data.Chunks()) {
			for (auto row_id : chunk.data[physical_col_count].Values<int64_t>()) {
				result->row_ids.push_back(row_id.GetValueUnsafe());
			}
			DataChunk phys_chunk;
			phys_chunk.InitializeEmpty(phys_types);
			for (idx_t i = 0; i < physical_col_count; i++) {
				phys_chunk.data[i].Reference(chunk.data[i]);
			}
			phys_chunk.SetChildCardinality(chunk.size());
			phys_data->Append(append_state, phys_chunk);
		}
		result->data = std::move(phys_data);
	} else {
		// Otherwise we just copy them
		result->data = std::move(gstate.global_inlined_data);
	}

	// push the inlined data into the transaction
	auto &transaction = DuckLakeTransaction::Get(context, table.ParentCatalog());
	// other catalogs store VARIANT in the Parquet encoding, which refuses such values at commit
	if (transaction.GetMetadataManager().TypeIsNativelySupported(LogicalType::VARIANT())) {
		VerifyParquetVariants(*result->data);
	}
	auto &catalog = table.ParentCatalog().Cast<DuckLakeCatalog>();
	// the server of a REST catalog decides itself whether the rows need a new inlined table
	if (!catalog.IsREST() && (table.GetInlinedDataTables().empty() ||
	                          !table.HasCurrentInlinedDataTable(
	                              catalog.GetTableSchemaVersions(transaction, table.GetTableId()).last_change))) {
		transaction.SetRequiresNewInlinedTable(true);
	}
	transaction.AppendInlinedData(context, table.GetTableId(), std::move(result));
	return OperatorFinalResultType::FINISHED;
}

string DuckLakeInlineData::GetName() const {
	return "DUCKLAKE_INLINE_DATA";
}

} // namespace duckdb
