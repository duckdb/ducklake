//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_inline_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/common/index_vector.hpp"
#include "storage/ducklake_stats.hpp"
#include "common/ducklake_data_file.hpp"

namespace duckdb {
class DuckLakeInsert;
class DuckLakeTableEntry;
class PhysicalPlanGenerator;
struct DuckLakeInlinedData;

class DuckLakeInlineData : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

public:
	DuckLakeInlineData(PhysicalPlan &physical_plan, PhysicalOperator &child, Catalog &catalog, idx_t inline_row_limit);

	Catalog &catalog;
	idx_t inline_row_limit;
	optional_ptr<DuckLakeInsert> insert;
	//! Whether the rows are new versions of updated rows
	bool is_update = false;
	//! Whether the copy keeps the order in which the rows leave this operator
	bool preserve_order = false;
	//! The rows that the sorts and windows below have read so far, if all of their rows get here
	atomic<idx_t> counted_rows {0};

public:
	//! Makes the rows keep their order, for a copy that depends on it
	void PreserveOrder(PhysicalPlanGenerator &planner);

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const override;
	OperatorFinalResultType OperatorFinalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                                         OperatorFinalizeInput &input) const override;

	bool RequiresFinalExecute() const override {
		return true;
	}
	bool RequiresOperatorFinalize() const override {
		return true;
	}
	bool ParallelOperator() const override {
		return true;
	}
	string GetName() const override;

	static void RecomputeColumnStats(DuckLakeTableEntry &table, DuckLakeInlinedData &inlined_data);
};

} // namespace duckdb
