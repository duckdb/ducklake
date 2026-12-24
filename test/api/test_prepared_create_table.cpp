#include "catch.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

// Named like an SQL test, so a pattern such as test/* selects it too
TEST_CASE("test/api/test_prepared_create_table.cpp", "[ducklake]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);
	for (string extension : {"ducklake", "parquet"}) {
		if (con.Query("LOAD " + extension)->HasError()) {
			SKIP_TEST("requires the " + extension + " extension");
			return;
		}
	}
	REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:" + TestCreatePath("prepared_create_table.db") +
	                          "' AS lake (DATA_PATH '" + TestCreatePath("prepared_create_table") + "')"));
	REQUIRE_NO_FAIL(con.Query("CREATE SCHEMA lake.s"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.t (i INTEGER)"));

	// PREPARE does not take these statements, a client can prepare them
	for (auto &statement : {"CREATE TABLE lake.s.created (i INTEGER)",
	                        "CREATE TABLE lake.s.created_as AS SELECT range AS i FROM range(1000)"}) {
		REQUIRE_NO_FAIL(con.Query("INSERT INTO lake.t VALUES (1)"));
		auto prepared = con.Prepare(statement);
		REQUIRE(!prepared->HasError());
		// The snapshot before the insert has the latest schema version too, its expiry drops the cached schema
		auto expired = other.Query("SELECT max(schema_version) = (SELECT max(schema_version) FROM lake.snapshots()) "
		                           "FROM ducklake_expire_snapshots('lake', older_than => now())");
		REQUIRE(CHECK_COLUMN(expired, 0, {true}));
		REQUIRE_NO_FAIL(prepared->Execute());
	}

	auto result = con.Query("SELECT table_name FROM duckdb_tables() WHERE schema_name = 's' ORDER BY table_name");
	REQUIRE(CHECK_COLUMN(result, 0, {"created", "created_as"}));
	result = con.Query("SELECT count(*), sum(i) FROM lake.s.created_as");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE(CHECK_COLUMN(result, 1, {499500}));
}
