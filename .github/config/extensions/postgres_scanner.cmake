# Note: tests for postgres_scanner are currently not run. All of them need a postgres server running. One test
#       uses a remote rds server but that's not something we want to run here.
if (NOT MINGW AND NOT ${WASM_ENABLED})
    set(POSTGRES_SCANNER_GIT_URL https://github.com/duckdb/duckdb-postgres)
    set(POSTGRES_SCANNER_GIT_TAG a179fcad0e5278b44ea314bcb298134f0541a393)
    # The patches of DuckDB, if any, followed by the ones of this repository, the first declaration is used
    set(POSTGRES_SCANNER_PATCH_DIR ${CMAKE_BINARY_DIR}/ducklake_patches/postgres_scanner)
    set(POSTGRES_SCANNER_DUCKDB_PATCH_DIR ${DUCKDB_MODULE_BASE_DIR}/.github/patches/extensions/postgres_scanner)
    file(REMOVE_RECURSE ${POSTGRES_SCANNER_PATCH_DIR})
    if (EXISTS ${POSTGRES_SCANNER_DUCKDB_PATCH_DIR})
        file(COPY ${POSTGRES_SCANNER_DUCKDB_PATCH_DIR}/ DESTINATION ${POSTGRES_SCANNER_PATCH_DIR})
    endif()
    file(COPY ${CMAKE_CURRENT_LIST_DIR}/../../patches/extensions/postgres_scanner/
            DESTINATION ${POSTGRES_SCANNER_PATCH_DIR})
    include(FetchContent)
    FetchContent_Declare(
            postgres_scanner_extension_fc
            GIT_REPOSITORY ${POSTGRES_SCANNER_GIT_URL}
            GIT_TAG ${POSTGRES_SCANNER_GIT_TAG}
            GIT_SUBMODULES database-connector
            PATCH_COMMAND ${Python3_EXECUTABLE} ${DUCKDB_MODULE_BASE_DIR}/scripts/apply_extension_patches.py
                          ${POSTGRES_SCANNER_PATCH_DIR}/
            SOURCE_SUBDIR __duckdb_no_add_subdirectory__
    )
    duckdb_extension_load(postgres_scanner
            GIT_URL ${POSTGRES_SCANNER_GIT_URL}
            GIT_TAG ${POSTGRES_SCANNER_GIT_TAG}
            SUBMODULES database-connector
            APPLY_PATCHES
            )
 endif()
