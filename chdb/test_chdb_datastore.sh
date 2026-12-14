#!/bin/bash
# Run chdb's DataStore test suite against the freshly-built chdb-core wheel.
#
# This script selects a chdb (chdb-io/chdb) release tag, clones the
# repository at that tag, layers the chdb wrapper package on top of the
# already-installed chdb-core wheel, and executes datastore/tests/ via pytest.
# A local ClickHouse server is started automatically by the datastore tests'
# conftest.py for integration tests that need a remote server. ClickHouse has no
# server for Windows, so there those tests are deselected instead
# (build/datastore_skip_server.py).
#
# Pre-requisites:
#   - chdb-core wheel must already be installed in the active Python env
#     (e.g. via `pip install dist/*.whl`).
#
# Optional environment variables:
#   CHDB_TAG       - pin to a specific chdb tag (default: latest release tag)
#   PYTHON         - python binary to use (default: python from PATH)
#   PYTEST_ARGS    - additional pytest args (default: "-v --tb=short")
#   KEEP_WORKDIR   - if set, do not remove the cloned chdb directory on exit
#   CHDB_DATASTORE_SKIP_SERVER
#                  - 1 deselects the tests that need a ClickHouse server, 0 runs
#                    them (default: 1 on Windows, 0 elsewhere)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$(uname -s)" in
    MINGW* | MSYS* | CYGWIN*) ON_WINDOWS=1 ;;
    *) ON_WINDOWS=0 ;;
esac
PYTHON="${PYTHON:-python}"
PYTEST_ARGS="${PYTEST_ARGS:--v --tb=short}"

echo "=============================================="
echo "chdb DataStore tests against chdb-core build"
echo "=============================================="
echo "Python: $(${PYTHON} --version) ($(command -v ${PYTHON}))"

if ! ${PYTHON} -c "import chdb" 2>/dev/null; then
    echo "ERROR: chdb (engine from chdb-core) is not importable in this Python." >&2
    echo "Install the chdb-core wheel first: pip install dist/*.whl" >&2
    exit 1
fi

CORE_VERSION=$(${PYTHON} -c "import chdb; print(chdb.query('SELECT version()', 'CSV').bytes().decode().strip())" 2>/dev/null || echo "unknown")
echo "chdb-core engine version: ${CORE_VERSION}"

# curl below gets GITHUB_TOKEN explicitly, but git does not read it, so the
# clone and the ls-remote fallback go out anonymous. On a shared runner egress
# GitHub throttles those to 401, git then tries to prompt for a username, finds
# no tty, and exits 128. GIT_CONFIG_* is the same channel actions/checkout uses:
# environment only, never written to disk, inherited by every child process.
if [ -n "${GITHUB_TOKEN:-}" ]; then
    export GIT_CONFIG_COUNT=1
    export GIT_CONFIG_KEY_0="http.https://github.com/.extraheader"
    GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 | tr -d '\n')"
    export GIT_CONFIG_VALUE_0
fi

resolve_latest_chdb_tag() {
    local i auth=() body tag
    [ -n "${GITHUB_TOKEN:-}" ] && auth=(-H "Authorization: Bearer ${GITHUB_TOKEN}")
    # Primary path: GitHub API. Keeps pre-release filtering semantics.
    for i in 1 2 3; do
        # ${auth[@]+"${auth[@]}"} expands to nothing if 'auth' is an empty
        # array — needed for macOS bash 3.2 + `set -u`, which otherwise
        # treats "${auth[@]}" as an unbound variable.
        body=$(curl -fsSL ${auth[@]+"${auth[@]}"} \
            https://api.github.com/repos/chdb-io/chdb/releases/latest 2>/dev/null) || body=""
        if [ -n "$body" ]; then
            tag=$(printf '%s' "$body" \
                | ${PYTHON} -c "import json, sys; print(json.load(sys.stdin)['tag_name'])" 2>/dev/null) || tag=""
            if [ -n "$tag" ]; then
                printf '%s' "$tag"
                return 0
            fi
        fi
        sleep $((i * 5))
    done
    # Fallback: git ls-remote. Bypasses the GitHub API rate limit entirely
    # when the shared runner IP pool exhausts the unauthenticated 60/h quota.
    echo "GitHub API failed after 3 attempts; falling back to git ls-remote..." >&2
    tag=$(git ls-remote --tags --refs --sort=-v:refname https://github.com/chdb-io/chdb.git 'v*' 2>/dev/null \
        | head -1 | awk '{print $2}' | sed 's|refs/tags/||')
    if [ -n "$tag" ]; then
        printf '%s' "$tag"
        return 0
    fi
    return 1
}

if [ -z "${CHDB_TAG:-}" ]; then
    echo "Resolving latest chdb release tag from GitHub..."
    CHDB_TAG=$(resolve_latest_chdb_tag) || {
        echo "ERROR: failed to resolve latest chdb release tag" >&2
        exit 1
    }
fi
echo "Using chdb tag: ${CHDB_TAG}"

WORKDIR=$(mktemp -d -t chdb-tests-XXXXXX)
if [ -z "${KEEP_WORKDIR:-}" ]; then
    trap 'rm -rf "${WORKDIR}"' EXIT
else
    echo "KEEP_WORKDIR set; workdir will remain at ${WORKDIR}"
fi

CHDB_SRC="${WORKDIR}/chdb"
echo "Cloning chdb-io/chdb@${CHDB_TAG} into ${CHDB_SRC}..."
git clone --depth 1 --branch "${CHDB_TAG}" https://github.com/chdb-io/chdb.git "${CHDB_SRC}"
echo "Resolved chdb revision: $(git -C "${CHDB_SRC}" rev-parse HEAD)"

echo "Installing chdb wrapper on top of chdb-core (no deps to preserve local chdb-core)..."
${PYTHON} -m pip install --no-deps --force-reinstall "${CHDB_SRC}"

echo "Installing test dependencies (pytest, pytest-timeout, hypothesis)..."
${PYTHON} -m pip install --upgrade pytest pytest-timeout hypothesis
echo "DataStore Python dependency snapshot (package versions only):"
${PYTHON} -m pip list --format=freeze

cd "${CHDB_SRC}"

echo "Sanity check: chdb wrapper version after install"
${PYTHON} -c "import chdb; print('chdb pkg version:', getattr(chdb, '__version__', 'unknown'))"
${PYTHON} -c "from datastore import DataStore; print('datastore import OK')"

echo "=============================================="
echo "Running pytest from datastore/ on tests/"
echo "(cwd=datastore so 'from tests.test_utils import ...' resolves to datastore/tests/)"
echo "=============================================="
cd "${CHDB_SRC}/datastore"

# These upstream tests are marked strict-xfail for bugs that chdb-core has
# since fixed (non-ASCII string values scanned through Python(df) used to
# carry a trailing NUL byte, breaking SQL string equality), so they now
# XPASS(strict) and would fail the run. Deselect them until the upstream
# chdb tag drops the xfail markers.
# Both path forms are passed because pytest resolves --deselect node ids
# against the rootdir (the clone root, where the configfile lives) on
# pytest >= 9, but against the invocation dir on older versions; deselect
# silently ignores whichever form does not match.
DESELECT_FIXED_XFAILS="\
 --deselect datastore/tests/test_exploratory_batch11_advanced_indexing.py::TestAdvancedStringOperations::test_str_normalize \
 --deselect datastore/tests/test_exploratory_batch16_index_copy_edge.py::TestUnicodeAndSpecialCharacters::test_unicode_string_values \
 --deselect tests/test_exploratory_batch11_advanced_indexing.py::TestAdvancedStringOperations::test_str_normalize \
 --deselect tests/test_exploratory_batch16_index_copy_edge.py::TestUnicodeAndSpecialCharacters::test_unicode_string_values"

# polars 2.0 returns a Series from pl.from_arrow() on an object that only exports
# __arrow_c_stream__ (polars 1.x returned a DataFrame; pl.DataFrame() still does), so
# this upstream test, which calls pl.from_arrow(ds), fails on any polars 2.x. It used
# to skip because no polars was installed. Deselect it until the upstream chdb tag
# builds the frame with pl.DataFrame().
DESELECT_POLARS2="\
 --deselect datastore/tests/test_arrow_interop.py::TestArrowCStream::test_polars_consumes_datastore \
 --deselect tests/test_arrow_interop.py::TestArrowCStream::test_polars_consumes_datastore"

# pandas 3.1 made the year column of dt.isocalendar() Int32 instead of UInt32
# (pandas-dev/pandas#66851), while DataStore still casts the ISO year to UInt32, so
# this upstream test's dtype check fails on any pandas >= 3.1. Deselect it until
# the upstream chdb tag follows pandas.
DESELECT_PANDAS31="\
 --deselect datastore/tests/test_exploratory_batch53_module_funcs_casewhen.py::TestDateTimeAdvanced::test_isocalendar_year \
 --deselect tests/test_exploratory_batch53_module_funcs_casewhen.py::TestDateTimeAdvanced::test_isocalendar_year"

# chdb-core returns Decimal columns as object columns of decimal.Decimal, not float64
# (chdb-io/chdb#673), so this upstream test's dtype check fails. Deselect it until
# the upstream chdb tag includes chdb-io/chdb#748.
DESELECT_EXACT_DECIMAL="\
 --deselect datastore/tests/test_clickhouse_type_roundtrip.py::TestClickHouseTypeRoundTrip::test_decimal_maps_to_float64 \
 --deselect tests/test_clickhouse_type_roundtrip.py::TestClickHouseTypeRoundTrip::test_decimal_maps_to_float64"

# chdb-core stores bytes values in String columns as their bytes, not their repr
# (chdb-io/chdb#675), and these upstream tests expect the repr. Deselect them until
# the upstream chdb tag includes chdb-io/chdb#748.
DESELECT_RAW_BYTES="\
 --deselect datastore/tests/test_blob_column.py::TestBlobColumn::test_blob_column_head_tail \
 --deselect datastore/tests/test_blob_column.py::TestBlobColumn::test_filter_with_blob_column \
 --deselect datastore/tests/test_blob_column.py::TestBlobColumn::test_select_blob_column \
 --deselect tests/test_blob_column.py::TestBlobColumn::test_blob_column_head_tail \
 --deselect tests/test_blob_column.py::TestBlobColumn::test_filter_with_blob_column \
 --deselect tests/test_blob_column.py::TestBlobColumn::test_select_blob_column"

# No ClickHouse server runs on Windows, so there the tests that need one are
# deselected by a pytest plugin; `python -m` puts the cwd on sys.path for -p.
SKIP_SERVER_PLUGIN=""
if [ "${CHDB_DATASTORE_SKIP_SERVER:-${ON_WINDOWS}}" = 1 ]; then
    cp "${SCRIPT_DIR}/build/datastore_skip_server.py" .
    SKIP_SERVER_PLUGIN="-p datastore_skip_server"
fi

# Upstream tests that fail on Windows only, each for an assumption of POSIX or a
# gap in DataStore, fixed upstream by chdb-io/chdb#822. Deselect them on Windows
# until the upstream chdb tag includes it:
#   - a Windows path pasted into SQL or Python source, where its backslashes are
#     escapes: TestDataStoreRunSql, test_raw_sql, test_override_setting_...
#   - f"file://{path}" with a Windows path, which DataStore read as no path:
#     test_file_uri_with_absolute_path, test_uri_file_scheme
#   - TSV files written in text mode, so with \r\n line ends, which DataStore read
#     without input_format_tsv_crlf_end_of_line: the *tab_delimiter and *-tsv tests
#   - pandas to_csv() into a text handle, which ends lines with \r\r\n on Windows:
#     TestWhereAliasConflictIntegration
#   - deleting a temporary file the test still holds open: TestIOOperationsRoundTrip,
#     TestToCSVChains, TestToParquetChains
#   - np.random.randint(), int32 on Windows, whose sums pandas keeps int32 and
#     DataStore widens to int64: the *benchmark_scenario tests
#   - files under /tmp, which on Windows is C:\tmp and usually missing: the
#     test_pandas_compat classes
#   - a connection to a closed local port, which Windows retries for about 2 s and
#     so reports as a timeout: test_connection_refused_real
# The list is an array because a parametrized id holds brackets, which an unquoted
# string would glob.
WINDOWS_KNOWN_FAILURES=(
    test_bugfixes.py::TestDataStoreRunSql
    test_sql_expressions.py::TestDataStoreRunSql
    test_migration_guide_examples.py::TestSQLStyle::test_raw_sql
    test_chdb_settings.py::TestChdbSettingsDataStoreInternal::test_override_setting_via_datastore_file_source
    test_from_uri.py::TestFromURIIntegrationWithExistingDataset::test_file_uri_with_absolute_path
    test_migration_guide_examples.py::TestDataStoreUri::test_uri_file_scheme
    test_kaggle_domains.py::TestReadCSVPandasCompatibility::test_read_csv_tab_delimiter
    test_kaggle_pandas_compat2.py::TestReadCSVPandasCompatibility::test_read_csv_tab_delimiter
    "test_read_csv_exponent_floats.py::test_issue_repro[read_csv-tsv]"
    "test_read_csv_exponent_floats.py::test_issue_repro[from_file-tsv]"
    test_chdb_integration.py::TestWhereAliasConflictIntegration
    test_exploratory_batch14_io_sql_validation.py::TestIOOperationsRoundTrip::test_to_csv_basic
    test_exploratory_batch14_io_sql_validation.py::TestIOOperationsRoundTrip::test_to_csv_with_filter
    test_exploratory_batch14_io_sql_validation.py::TestIOOperationsRoundTrip::test_to_parquet_basic
    test_exploratory_batch55_io_metadata_sort.py::TestToCSVChains::test_to_csv_to_file_after_filter
    test_exploratory_batch55_io_metadata_sort.py::TestToParquetChains
    test_benchmark_fixes.py::TestBenchmarkScenarios::test_groupby_agg_benchmark_scenario
    test_benchmark_fixes.py::TestBenchmarkScenarios::test_filter_groupby_sort_benchmark_scenario
    test_pandas_compat.py::TestSQLPushdownOptimizations
    test_pandas_compat.py::TestLazySeriesDataFrameCompat
    test_pandas_compat.py::TestGroupByAggMultiIndexColumns
    test_pandas_compat.py::TestSortStability
    test_error_messages.py::TestRealErrorTranslationIntegration::test_connection_refused_real
)
DESELECT_WINDOWS=()
if [ "${ON_WINDOWS}" = 1 ]; then
    for test in "${WINDOWS_KNOWN_FAILURES[@]}"; do
        DESELECT_WINDOWS+=(--deselect "datastore/tests/${test}" --deselect "tests/${test}")
    done
fi

set +e
${PYTHON} -m pytest tests/ ${PYTEST_ARGS} ${SKIP_SERVER_PLUGIN} ${DESELECT_FIXED_XFAILS} ${DESELECT_POLARS2} \
    ${DESELECT_PANDAS31} ${DESELECT_RAW_BYTES} ${DESELECT_EXACT_DECIMAL} \
    ${DESELECT_WINDOWS[@]+"${DESELECT_WINDOWS[@]}"}
TEST_EXIT_CODE=$?
set -e

if [ -z "${SKIP_SERVER_PLUGIN}" ]; then
    echo "Stopping ClickHouse test server (best effort)..."
    bash tests/stop_clickhouse_server.sh || true
fi

if [ ${TEST_EXIT_CODE} -ne 0 ]; then
    echo "DataStore tests FAILED (exit code ${TEST_EXIT_CODE}) on chdb tag ${CHDB_TAG}"
    exit ${TEST_EXIT_CODE}
fi

echo "=============================================="
echo "DataStore tests PASSED on chdb tag ${CHDB_TAG}"
echo "=============================================="
