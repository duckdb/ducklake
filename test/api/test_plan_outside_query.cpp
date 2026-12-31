#include "catch.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/planner.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// Named like an SQL test, so a pattern such as test/* selects it too
TEST_CASE("test/api/test_plan_outside_query.cpp", "[ducklake]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);
	for (string extension : {"ducklake", "parquet"}) {
		if (con.Query("LOAD " + extension)->HasError()) {
			SKIP_TEST("requires the " + extension + " extension");
			return;
		}
	}
	REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:" + TestCreatePath("plan_outside_query.db") + "' AS lake (DATA_PATH '" +
	                          TestCreatePath("plan_outside_query") + "', DATA_INLINING_ROW_LIMIT 10)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.t (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO lake.t FROM range(100)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO lake.t VALUES (1), (2), (3)"));

	// The shell plans a statement in a transaction of its own before it runs it, to print estimates.
	// The flush moves the inlined rows into a file, for the older snapshot too
	auto query = "SELECT count(*), sum(i) FROM lake.t AT (VERSION => 3) WHERE i >= 1";
	con.BeginTransaction();
	con.context->RunFunctionInTransaction([&]() {
		Planner planner(*con.context);
		planner.CreatePlan(std::move(con.ExtractStatements(query)[0]));
		Optimizer(*planner.binder, *con.context).Optimize(std::move(planner.plan));
	});
	con.Rollback();
	REQUIRE_NO_FAIL(other.Query("CALL ducklake_flush_inlined_data('lake')"));
	auto result = con.Query(query);
	REQUIRE(CHECK_COLUMN(result, 0, {102}));
	REQUIRE(CHECK_COLUMN(result, 1, {4956}));
}
