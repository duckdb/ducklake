# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(ducklake
        SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
)
duckdb_extension_statically_link(ducklake)

if(NOT DEFINED ENV{DISABLE_EXTENSIONS_FOR_TEST})
    duckdb_extension_load(icu)
    duckdb_extension_load(json)
    duckdb_extension_load(tpch)
    duckdb_extension_statically_link(icu json tpch)
endif()

# Linked only when built via CORE_EXTENSIONS
duckdb_extension_statically_link(httpfs aws)

set(DUCKLAKE_EXTENSION_CONFIG_DIR "${CMAKE_CURRENT_LIST_DIR}/.github/config/extensions/")
if($ENV{ENABLE_SQLITE_SCANNER})
    include("${DUCKLAKE_EXTENSION_CONFIG_DIR}/sqlite_scanner.cmake")
endif()

if($ENV{ENABLE_POSTGRES_SCANNER})
    include("${DUCKLAKE_EXTENSION_CONFIG_DIR}/postgres_scanner.cmake")
endif()

if($ENV{ENABLE_QUACK})
    include_directories(
            ${CMAKE_CURRENT_LIST_DIR}/duckdb/third_party/httplib
    )
    duckdb_extension_load(quack
            LOAD_TESTS
            GIT_URL https://github.com/duckdb/duckdb-quack.git
            GIT_TAG 02c9d4a085d7b4f4ad7846aefca8c8c1c78c2bd2
            SUBMODULES "extension-ci-tools"
            APPLY_PATCHES
    )
    duckdb_extension_statically_link(quack)
endif()