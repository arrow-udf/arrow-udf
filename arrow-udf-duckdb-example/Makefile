.PHONY: clean clean_all

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Keep the unstable V2 ABI version in sync with src/lib.rs and duckdb-neo.
EXTENSION_NAME=arrow_udf_duckdb_example
DUCKDB_TEST_VERSION=2.0.1
TARGET_DUCKDB_VERSION=v$(DUCKDB_TEST_VERSION)
USE_UNSTABLE_C_API=1

all: configure debug

# Include makefiles from DuckDB
include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/rust.Makefile

configure: venv platform extension_version

debug: build_extension_library_debug build_extension_with_metadata_debug
release: build_extension_library_release build_extension_with_metadata_release

test: test_debug
test_debug: test_extension_debug
test_release: test_extension_release

clean: clean_build clean_rust
clean_all: clean_configure clean
