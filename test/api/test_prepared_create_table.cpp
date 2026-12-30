#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

static idx_t GetCatalogVersion(Connection &con) {
	idx_t version = 0;
	con.context->RunFunctionInTransaction(
	    [&]() { version = Catalog::GetCatalog(*con.context, "lake").GetCatalogVersion(*con.context).GetIndex(); });
	return version;
}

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
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.t AS SELECT 0 AS i"));

	// PREPARE does not take these statements, a client can prepare them
	for (auto &statement : {"CREATE TABLE lake.s.created (i INTEGER)",
	                        "CREATE TABLE lake.s.created_as AS SELECT range AS i FROM range(1000)"}) {
		// After an insert the latest schema version has two snapshots, expiring the first one drops the cached schema
		REQUIRE_NO_FAIL(con.Query("INSERT INTO lake.t VALUES (1)"));
		auto prepared = con.Prepare(statement);
		REQUIRE(!prepared->HasError());
		auto prepared_version = GetCatalogVersion(con);
		REQUIRE_NO_FAIL(other.Query("CALL ducklake_expire_snapshots('lake', older_than => now())"));
		// The schema that is loaded again has a version of its own, so DuckDB binds the statement again
		REQUIRE(GetCatalogVersion(con) != prepared_version);
		REQUIRE_NO_FAIL(prepared->Execute());
	}

	auto result = con.Query("SELECT table_name FROM duckdb_tables() WHERE schema_name = 's' ORDER BY table_name");
	REQUIRE(CHECK_COLUMN(result, 0, {"created", "created_as"}));
	result = con.Query("SELECT count(*), sum(i) FROM lake.s.created_as");
	REQUIRE(CHECK_COLUMN(result, 0, {1000}));
	REQUIRE(CHECK_COLUMN(result, 1, {499500}));
}
