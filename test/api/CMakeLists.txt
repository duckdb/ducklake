# The test runner loads every bundle whose name ends with _tests
duckdb_add_test_bundle(ducklake_tests SOURCES test_plan_outside_query.cpp
                       test_prepared_create_table.cpp)
target_include_directories(ducklake_tests_loadable_extension
                           PRIVATE ${DUCKDB_MODULE_BASE_DIR}/test/include)
