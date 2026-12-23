#!/bin/bash
# Test libchdb.dll the way C programs use it: build the C API tests in examples/ against a libchdb
# package and run them. For Git Bash on Windows; .github/workflows/build_windows_x86_wheels.yml runs it.
#
# Usage: test_windows_libchdb.sh <directory with libchdb.dll, libchdb.dll.a, chdb.lib, chdb.h, chdb.hpp>
#
# MinGW gcc links every test through libchdb.dll.a. When cl.exe is on PATH (vcvars64.bat), some of
# them are also built with MSVC through chdb.lib, together with the C++ examples of chdb.hpp.
#
# Environment:
#   CC, CXX   MinGW compilers (default gcc, g++)
#   RUN       prefix to run a program with, e.g. wine
#   TESTS     only these tests, e.g. "chdbStub chdbArrowTest"
#
# Not here: chdbForkTest (Windows has no fork) and chdbSimple (chdbDlopen without the options).

set -euo pipefail

PACKAGE="$(cd "$1" && pwd)"
EXAMPLES="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../examples" && pwd)"
CC=${CC:-gcc}
CXX=${CXX:-g++}
RUN=${RUN:-}
WORK="${EXAMPLES}/windows-build"

rm -rf "${WORK}"
mkdir -p "${WORK}/mingw" "${WORK}/msvc"

# nanoarrow, for the tests that build or read Arrow data, as in examples/runArrowStreamParse.sh.
NANOARROW="${WORK}/nanoarrow"
mkdir -p "${NANOARROW}"
curl -fsSL --retry 3 https://github.com/apache/arrow-nanoarrow/releases/download/apache-arrow-nanoarrow-0.8.0/apache-arrow-nanoarrow-0.8.0.tar.gz |
    tar xzf - -C "${NANOARROW}" --strip-components=1
sed -e 's/@NANOARROW_VERSION_MAJOR@/0/g' -e 's/@NANOARROW_VERSION_MINOR@/8/g' \
    -e 's/@NANOARROW_VERSION_PATCH@/0/g' -e 's/@NANOARROW_VERSION@/0.8.0/g' \
    -e 's/@NANOARROW_NAMESPACE_DEFINE@//g' \
    "${NANOARROW}/src/nanoarrow/nanoarrow_config.h.in" > "${NANOARROW}/src/nanoarrow/nanoarrow_config.h"
NA="${NANOARROW}/src/nanoarrow"
FLATCC="${NANOARROW}/thirdparty/flatcc"
NANOARROW_SOURCES=("${NA}/common/array.c" "${NA}/common/schema.c" "${NA}/common/utils.c" "${NA}/common/array_stream.c")
NANOARROW_IPC_SOURCES=("${NA}"/ipc/{decoder,encoder,reader,writer,codecs}.c
    "${FLATCC}"/src/runtime/{builder,emitter,verifier,refmap}.c)

FAILED=()

# run <directory> <program> [argument...]: the program finds libchdb.dll next to itself.
run() {
    local dir=$1 program=$2 code=0
    shift 2
    echo "=== ${dir##*/}/${program} $*"
    (cd "${dir}" && timeout 300 ${RUN} "./${program}.exe" "$@") || code=$?
    if [ "${code}" -ne 0 ]; then
        echo "!!! ${dir##*/}/${program} exited with ${code}"
        FAILED+=("${dir##*/}/${program}")
    fi
}

wanted() { [ -z "${TESTS:-}" ] || [[ " ${TESTS} " == *" $1 "* ]]; }

cp "${PACKAGE}/libchdb.dll" "${WORK}/mingw/"
mingw() {
    local name=$1
    shift
    wanted "${name}" || return 0
    # The programs expect MinGW's C99 printf ("%zu", "%lld"), whichever C runtime this gcc uses.
    "${CC}" -std=gnu11 -O1 -Wall -Wno-unused-function -Wno-attributes -D__USE_MINGW_ANSI_STDIO=1 \
        -I"${PACKAGE}" -I"${EXAMPLES}/../programs/local" -I"${NANOARROW}/src" -I"${FLATCC}/include" -DFLATCC_PORTABLE \
        "${EXAMPLES}/${name}.c" "$@" -L"${PACKAGE}" -lchdb -lws2_32 -static -lpthread -o "${WORK}/mingw/${name}.exe"
}

echo "Building with $("${CC}" --version | head -n 1)"
SIMPLE=(chdbStub chdbDlopen chdbVersionHeaderTest chdbVersionTest chdbConnSettingsTest chdbConnSetGetTest
    chdbResultSchemaTest chdbStackTraceTest chdbStreamErrorTest chdbQueryParamsTest chdbStreamQueryEofTest
    chdbInsertProgressTest chdbStreamInsertTest chdbArrowTest chdbDurableAbiTest chdbForeignStackTest
    chdbHostColumnsTest chdbDatabaseAndMultiPathTest chdbInterruptAndSessionTest chdbAsanRegressionTest
    chdbShutdownTest)
pids=()
for name in "${SIMPLE[@]}"; do mingw "${name}" & pids+=($!); done
mingw chdbArrowQueryTest "${NANOARROW_SOURCES[@]}" & pids+=($!)
mingw chdbScalarUDFTest "${NANOARROW_SOURCES[@]}" & pids+=($!)
mingw chdbArrowStreamParse "${NANOARROW_SOURCES[@]}" "${NANOARROW_IPC_SOURCES[@]}" & pids+=($!)
mingw chdbAdbcTest & pids+=($!)
# The default stack of MSVC-linked programs, for the test of small stacks.
mingw chdbWindowsDllTest -Wl,--stack,1048576 & pids+=($!)
for pid in "${pids[@]}"; do wait "${pid}"; done

# As in examples/runScalarUDFTest.sh: one of its tests needs a query result cache on disk.
cat > "${WORK}/mingw/query_cache.xml" <<EOF
<clickhouse><filesystem_caches><query_results><path>query_results/</path><max_size>16Mi</max_size><max_file_segment_size>4Mi</max_file_segment_size></query_results></filesystem_caches></clickhouse>
EOF

for name in "${SIMPLE[@]}" chdbArrowQueryTest chdbArrowStreamParse chdbWindowsDllTest; do
    wanted "${name}" && run "${WORK}/mingw" "${name}"
done
wanted chdbScalarUDFTest && run "${WORK}/mingw" chdbScalarUDFTest query_cache.xml
wanted chdbAdbcTest && run "${WORK}/mingw" chdbAdbcTest libchdb.dll

if command -v cl.exe >/dev/null; then
    cp "${PACKAGE}/libchdb.dll" "${WORK}/msvc/"
    # MSYS would rewrite options such as /W3 into paths.
    export MSYS2_ARG_CONV_EXCL='*'
    msvc() { # <source> [option...]
        local source=$1 name=${1%.*}
        shift
        wanted "${name}" || return 0
        (cd "${WORK}/msvc" && cl.exe -nologo -W3 -WX "$@" -I"$(cygpath -w "${PACKAGE}")" "$(cygpath -w "${EXAMPLES}/${source}")" \
            -link -LIBPATH:"$(cygpath -w "${PACKAGE}")" chdb.lib -OUT:"${name}.exe")
        run "${WORK}/msvc" "${name}"
    }
    echo "Building with MSVC"
    for name in chdbVersionHeaderTest chdbVersionTest chdbQueryParamsTest chdbStreamErrorTest; do
        msvc "${name}.c" -std:c11 -D_CRT_SECURE_NO_WARNINGS
    done
    for name in chdbCppBasic chdbCppAdvanced chdbCppErrorHandling chdbCppStreaming; do
        msvc "${name}.cpp" -std:c++20 -EHsc
    done
elif [ -z "${RUN}" ]; then
    echo "cl.exe is not on PATH" >&2
    exit 1
fi

echo
if [ ${#FAILED[@]} -ne 0 ]; then
    echo "FAILED: ${FAILED[*]}"
    exit 1
fi
echo "All C API tests passed"
