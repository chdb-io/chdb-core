#!/bin/bash

set -e

build_type=${1:-RelWithDebInfo}

MY_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"

. ${MY_DIR}/../vars.sh

BUILD_DIR=${PROJ_DIR}/buildlib

# The archive keeps a function only if ForceFunctionReferences.cpp references it; fail before
# the build rather than ship an archive without the functions the file is missing.
python3 ${MY_DIR}/generate_force_references.py --check

HDFS="-DENABLE_HDFS=1 -DENABLE_GSASL_LIBRARY=1 -DENABLE_KRB5=1"
MYSQL="-DENABLE_MYSQL=1"
ICU="-DENABLE_ICU=1 -DCHDB_ICU_MINIMAL_DATA=0"
RUST_FEATURES="-DENABLE_RUST=0"
JEMALLOC="-DENABLE_JEMALLOC=0"
LLVM="-DENABLE_EMBEDDED_COMPILER=0 -DENABLE_DWARF_PARSER=0"
if [ "$(uname)" == "Darwin" ]; then
    export CXX=$(brew --prefix llvm@21)/bin/clang++
    export CC=$(brew --prefix llvm@21)/bin/clang
    export PATH=$(brew --prefix llvm@21)/bin:$PATH
    GLIBC_COMPATIBILITY="-DGLIBC_COMPATIBILITY=0"
    UNWIND="-DUSE_UNWIND=0"
    HDFS="-DENABLE_HDFS=0 -DENABLE_GSASL_LIBRARY=0 -DENABLE_KRB5=0"
    # ICU with a trimmed data set (135 KB instead of 33 MB), see contrib/icudata-minimal.
    ICU="-DENABLE_ICU=1 -DCHDB_ICU_MINIMAL_DATA=1"
    CPU_FEATURES="-DENABLE_AVX=0 -DENABLE_AVX2=0"
elif [ "$(uname)" == "Linux" ]; then
    # The Linux toolchain files default to a fully static musl build (USE_MUSL=ON) since
    # ClickHouse 26.11. chDB is loaded into glibc processes, so it keeps the glibc sysroot.
    GLIBC_COMPATIBILITY="-DGLIBC_COMPATIBILITY=1 -DUSE_MUSL=0"
    UNWIND="-DUSE_UNWIND=1"
    if [ "$(uname -m)" == "x86_64" ]; then
        CPU_FEATURES="-DENABLE_AVX=1 -DENABLE_AVX2=0"
    else
        CPU_FEATURES="-DENABLE_AVX=0 -DENABLE_AVX2=0 -DNO_ARMV81_OR_HIGHER=1"
    fi
else
    echo "OS not supported"
    exit 1
fi

if [ ! -d $BUILD_DIR ]; then
    mkdir $BUILD_DIR
fi

cd ${BUILD_DIR}
CMAKE_ARGS="-DCMAKE_BUILD_TYPE=${build_type} -DENABLE_THINLTO=0 -DENABLE_TESTS=0 -DENABLE_CLICKHOUSE_SERVER=0 -DENABLE_CLICKHOUSE_CLIENT=0 \
    -DENABLE_CLICKHOUSE_KEEPER=0 -DENABLE_CLICKHOUSE_KEEPER_CONVERTER=0 -DENABLE_CLICKHOUSE_LOCAL=1 -DENABLE_CLICKHOUSE_SU=0 -DENABLE_CLICKHOUSE_BENCHMARK=0 \
    -DENABLE_AZURE_BLOB_STORAGE=1 -DENABLE_CLICKHOUSE_COPIER=0 -DENABLE_CLICKHOUSE_DISKS=0 -DENABLE_CLICKHOUSE_FORMAT=0 -DENABLE_CLICKHOUSE_GIT_IMPORT=0 \
    -DENABLE_AWS_S3=1 -DENABLE_HIVE=0 -DENABLE_AVRO=1 \
    -DENABLE_CLICKHOUSE_OBFUSCATOR=0 -DENABLE_CLICKHOUSE_ODBC_BRIDGE=0 -DENABLE_CLICKHOUSE_STATIC_FILES_DISK_UPLOADER=0 \
    -DENABLE_KAFKA=1 -DENABLE_LIBPQXX=1 -DENABLE_NATS=0 -DENABLE_AMQPCPP=0 -DENABLE_NURAFT=1 \
    -DENABLE_CASSANDRA=0 -DENABLE_ODBC=0 ${NLP} \
    -DENABLE_LDAP=0 \
    -DENABLE_CLIENT_AI=1 \
    ${MYSQL} \
    -DUSE_MONGODB=1 \
    -DENABLE_USEARCH=1 -DENABLE_SIMSIMD=1 \
    ${HDFS} \
    -DENABLE_LIBRARIES=0 -DENABLE_SQIDS=1 -DENABLE_ULID=1 ${RUST_FEATURES} \
    ${GLIBC_COMPATIBILITY} \
    -DENABLE_UTILS=0 ${LLVM} ${UNWIND} \
    ${ICU} -DENABLE_UTF8PROC=1 ${JEMALLOC} \
    -DENABLE_PARQUET=1 -DENABLE_ARROW_LIBRARY=1 -DENABLE_ROCKSDB=1 -DENABLE_SQLITE=1 -DENABLE_VECTORSCAN=1 \
    -DENABLE_PROTOBUF=1 -DENABLE_THRIFT=1 -DENABLE_MSGPACK=1 \
    -DENABLE_BROTLI=1 -DENABLE_H3=1 -DENABLE_CURL=1 \
    -DENABLE_CLICKHOUSE_ALL=0 -DUSE_STATIC_LIBRARIES=1 -DSPLIT_SHARED_LIBRARIES=0 \
    -DENABLE_SIMDJSON=1 -DENABLE_RAPIDJSON=1 \
    ${CPU_FEATURES} \
    -DENABLE_AVX512=0 -DENABLE_AVX512_VBMI=0 \
    -DENABLE_SIMDUTF=1 \
    -DENABLE_LIBFIU=1 \
    -DCHDB_VERSION=${CHDB_VERSION} \
    "

cmake ${CMAKE_ARGS} -DENABLE_PYTHON=0 -DCHDB_STATIC_LIBRARY_BUILD=1 ..
ninja -d keeprsp

BINARY=${BUILD_DIR}/programs/clickhouse
rm -f ${BINARY}

cd ${BUILD_DIR}
ninja -d keeprsp -v > build.log || true

ccache -s || true

cd ${MY_DIR}

# Create static library
echo "Creating static library libchdb.a..."
python3 create_static_libchdb.py
if [ $? -ne 0 ]; then
    echo "Error: Failed to create static library"
    exit 1
fi

# Prepare cpp-example directory and copy header file
echo "Preparing cpp-example directory..."
cd ${MY_DIR}/cpp-example
cp ${PROJ_DIR}/programs/local/chdb.h .
cp ${MY_DIR}/libchdb.a .
echo "Copied chdb.h and libchdb.a to cpp-example directory"

# Compile example program
echo "Compiling chdb_example.cpp..."
if [ "$(uname)" == "Darwin" ]; then
    CLANG_CMD="$(brew --prefix llvm@21)/bin/clang"
    ${CLANG_CMD} chdb_example.cpp -o chdb_example -mmacosx-version-min=10.15 -L. -lchdb -liconv -framework CoreFoundation -framework Security -Wl,-map,chdb_example.map
else
    CLANG_CMD="clang"
    ${CLANG_CMD} chdb_example.cpp -o chdb_example -L. -lchdb -lpthread -ldl -lc -lm -lrt -Wl,-Map=chdb_example.map -Wl,--allow-multiple-definition
fi
if [ $? -ne 0 ]; then
    echo "Error: Failed to compile chdb_example.cpp"
    exit 1
fi

# Copy map file to parent directory for analysis
echo "Copying chdb_example.map to parent directory..."
cp chdb_example.map ${MY_DIR}/
cd ${MY_DIR}

# Analyze map file to extract chdb objects
echo "Analyzing map file to extract chdb objects..."
python3 extract_chdb_objects.py
if [ $? -ne 0 ]; then
    echo "Error: Failed to analyze map file"
    exit 1
fi

# Create minimal libchdb.a based on extracted objects
echo "Creating minimal libchdb.a..."
python3 create_minimal_libchdb.py
if [ $? -ne 0 ]; then
    echo "Error: Failed to create minimal libchdb.a"
    exit 1
fi

# Strip the libchdb_minimal.a
if [ ${build_type} == "Debug" ]; then
    echo -e "\nDebug build, skip strip"
else
    echo -e "\nStrip debug info from libchdb_minimal.a:"
    if [ "$(uname)" == "Darwin" ]; then
        ${STRIP} -S libchdb_minimal.a
    else
        ${STRIP} --strip-debug --remove-section=.comment --remove-section=.note libchdb_minimal.a
    fi
fi

# Make sure a consumer's own references can no longer bind to anything the archive bundles
# besides the C API: the libc++/libc++abi/libunwind of chdb-io/chdb-rust#53, zstd, OpenSSL and
# the rest. Linux merges the archive into one object that keeps only the C API global; ld64
# cannot do the same (see rename_static_lib_symbols_macos.py), so on macOS every other symbol
# is renamed instead.
# After minimisation, which needs the per-member layout and the original names, and before
# the Go test and the gates, which must see the archive as shipped.
#
# Linux also gets the split archive chdb-go ships in Go modules (chdb-io/chdb-core#342): the
# same isolation, in shards of a bounded size rather than one object of over a gigabyte. It is
# made from the same minimised archive, so before prelinking rewrites that in place.
if [ "$(uname)" == "Linux" ]; then
    # The transformation itself, on small fixtures, in seconds: before it runs on the real
    # archive.
    bash ${MY_DIR}/test_split_static_lib.sh
    python3 ${MY_DIR}/split_static_lib.py ${MY_DIR}/libchdb_minimal.a ${MY_DIR}/libchdb_split.a \
        --manifest ${MY_DIR}/libchdb_split.json --version "${CHDB_VERSION}"
    bash ${MY_DIR}/prelink_static_lib.sh ${MY_DIR}/libchdb_minimal.a
else
    python3 ${MY_DIR}/rename_static_lib_symbols_macos.py ${MY_DIR}/libchdb_minimal.a \
        --objcopy llvm-objcopy --nm llvm-nm
fi


# Test with Go example
bash ${MY_DIR}/test_go_example.sh ${MY_DIR}/libchdb_minimal.a
if [ "$(uname)" == "Linux" ]; then
    # With a plain -lchdb rather than --whole-archive: the shards' anchor ring has to pull
    # them all in, and the example's registration checks fail if it does not.
    GO_BUILD_TAGS=chdb_plain_link bash ${MY_DIR}/test_go_example.sh ${MY_DIR}/libchdb_split.a
fi

# Copy final library to project root
echo "Copying libchdb_minimal.a to project root as libchdb.a..."
cp ${MY_DIR}/libchdb_minimal.a ${PROJ_DIR}/libchdb.a
echo "Final libchdb.a created at ${PROJ_DIR}/libchdb.a"

# Print final library size
echo "Final libchdb.a size:"
ls -lh ${PROJ_DIR}/libchdb.a

# Symbol gate for the archive: the bundled runtime must stay hidden and the C API must stay
# reachable. Runs on both platforms - see chdb/build/check_static_lib_hermetic.sh.
bash ${MY_DIR}/check_static_lib_hermetic.sh ${PROJ_DIR}/libchdb.a ${PROJ_DIR}/programs/local/chdb.h

# The split archive, as shipped: libchdb_split.a and its manifest at the project root, gated
# like libchdb.a.
if [ "$(uname)" == "Linux" ]; then
    mv -f ${MY_DIR}/libchdb_split.a ${MY_DIR}/libchdb_split.json ${PROJ_DIR}/
    echo "Final libchdb_split.a created at ${PROJ_DIR}/libchdb_split.a:"
    ls -lh ${PROJ_DIR}/libchdb_split.a
    bash ${MY_DIR}/check_static_lib_hermetic.sh ${PROJ_DIR}/libchdb_split.a ${PROJ_DIR}/programs/local/chdb.h
    # Same registrations and query results as the prelinked libchdb.a of this build.
    bash ${MY_DIR}/check_static_lib_parity.sh ${PROJ_DIR}/libchdb.a ${PROJ_DIR}/libchdb_split.a ${PROJ_DIR}/programs/local/chdb.h
fi
