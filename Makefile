PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=ducklake
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# Core extensions that we need for crucial testing
DEFAULT_TEST_EXTENSION_DEPS=
# For cloud testing we also need these extensions
FULL_TEST_EXTENSION_DEPS=httpfs

# Stabilize all tests in CI, on the platforms with the fastest runners
ifneq ($(and $(CI),$(filter linux_amd64 linux_amd64_musl,$(DUCKDB_PLATFORM))),)
TEST_FLAGS:=--stabilize-tests
endif
# A slow arm64 runner in CI can take more than the default of 300 seconds for a batch of tests
ifneq ($(and $(CI),$(filter linux_arm64 linux_arm64_musl,$(DUCKDB_PLATFORM))),)
TEST_FLAGS:=--batch-timeout 900
endif
# ~[.] excludes hidden/slow (.test_slow) tests
T ?= $(TEST_FLAGS) "~[.]test/*"

# Aws and Azure have vcpkg dependencies and therefore need vcpkg merging
ifeq (${BUILD_EXTENSION_TEST_DEPS}, full)
	USE_MERGED_VCPKG_MANIFEST:=1
endif

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

generate-rest-api:
	python3 scripts/generate_rest_api.py

# Release build with clang source-based coverage of the DuckLake sources only, like `make codecov` in DuckDB
.PHONY: codecov
codecov: ${EXTENSION_CONFIG_STEP}
	mkdir -p build/codecov
	cmake $(GENERATOR) $(BUILD_FLAGS) $(EXT_RELEASE_FLAGS) $(VCPKG_MANIFEST_FLAGS) -DCMAKE_BUILD_TYPE=Release -DDUCKLAKE_COVERAGE=1 -S $(DUCKDB_SRCDIR) -B build/codecov
	cmake --build build/codecov --config Release

unittest_relassert:
	python3 duckdb/scripts/ci/run_tests.py build/relassert/test/unittest --batch-timeout 900 --max-retries 10 $(T)