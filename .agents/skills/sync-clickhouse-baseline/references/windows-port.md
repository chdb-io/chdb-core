# Windows port

ClickHouse merged its Windows port, ClickHouse PR #112824, on 2026-12-06; main has it since
the sync to `512a233a6dd`. Upstream builds `clickhouse.exe` with `ENABLE_LIBRARIES=OFF` and
runs it under Wine only. chDB's Windows build (`chdb/build_windows_on_linux.sh`) makes two DLLs,
`libchdb.dll` and the Python module `_chdb.pyd`, and builds more: Arrow, Parquet, Protobuf, Avro,
libarchive, usearch, MySQL, MongoDB, libfiu, S3, Azure, NuRaft (Keeper: the embedded Keeper and
KeeperMap), ICU with the trimmed data of `contrib/icudata-minimal`, cld2 and libstemmer.
`.github/workflows/build_windows_x86_wheels.yml` tests both on Windows, on sync pull requests too.

## In a sync

- Upstream's Windows code is upstream code. chDB's Windows changes, listed below, are chDB
  changes: keep them like any other.
- Upstream does not build for Windows what only chDB does (the libraries above, and the S3,
  Azure and data lake code). New upstream code there gets no Windows fix from upstream: give
  it the treatment upstream gives the code it builds (`OS_WINDOWS` branches,
  `pathFromString`/`pathToGenericString`, `appendObjectStorageKeySegment`,
  `PlatformFileIO`). The sync's own build is Linux only; the sync pull request's Windows
  workflow shows what breaks.

## chDB's Windows changes in upstream files

- `CMakeLists.txt`, `programs/CMakeLists.txt`: the targets of the two DLLs (`python3.lib` for the
  module, `.def` exports, DLL entry point, 8 MiB thread stacks); no `--unresolved-symbols=ignore-all`.
- `cmake/target.cmake`: `ARROW_STATIC`, `PARQUET_STATIC`, `UTF8PROC_STATIC`; libfiu and
  libarchive not forced off. `cmake/windows/toolchain-x86_64.cmake`: `MINGW_SYSROOT` reaches
  `try_compile`. `src/configure_config.cmake`: no Pulsar (POSIX sockets).
- `src/Common/mysqlxx/Transport.cpp`: the native MySQL client's sockets through Winsock; no
  Unix sockets.
- `contrib/*-cmake`: the Windows builds of arrow (`#undef OPTIONAL` for the generated
  Parquet code), avro, aws, azure, google-protobuf, icu (the COFF data file
  `contrib/icudata-minimal/windows/`, `U_STATIC_IMPLEMENTATION`), libarchive, libfiu,
  nuraft (boost.asio parsed before `Poco/UnWindows.h` drops `TRUE`/`FALSE`, asio's threads on),
  pybind11, thrift (`_thrift` without sockets) and usearch, with forwarding headers for MSVC-cased
  includes;
  libc++, libc++abi (`getentropy` into `cxa_thread_atexit_chdb.cpp`), libunwind, aws's cJSON and
  SimSIMD not exported from each DLL (`check_windows_library.py` and `check_windows_module.py` check it).
- `src/Disks/DiskLocal.cpp`: `renameExchange` swaps two files under a journal in
  `exchange_journal/`, which `loadMetadata.cpp` completes before loading after a crash;
  `supportsAtomicRename` in `atomicRename.cpp` is true, and `FailPoint.cpp` has the
  `rename_exchange_*` fail points. So `EXCHANGE TABLES`, `CREATE OR REPLACE` and refreshable
  views without `APPEND` work.
- `base/base/time.h`: `gmtime_r`. `base/poco/Foundation/src/Glob.cpp`: globbing from the
  wildcard-free prefix (8.3 names).
- `src/Client/ClientBase.cpp`: the stdin probe without `O_NONBLOCK`.
  `src/Common/Config/getLocalConfigPath.cpp`: no `/etc/clickhouse-local/config`.
  `src/Interpreters/Context.cpp`: UTF-8 paths of user-defined SQL objects.
- `src/Storages/MergeTree/MergeTreeDataPartWriterOnDisk.cpp`, `TextIndexUtils.cpp`: the
  rows of skip-index and text-index marks as 8 bytes. `Parquet/ReadManager.cpp`: an LLP64
  `std::max`.
- S3, Azure and the data lakes: keys and URLs joined as strings in the backups, the S3 and
  Azure configurations, `DatabaseS3`, the S3 disk's URI, the S3 and Azure HTTP clients'
  timeouts, `Credentials.cpp` (wingdi's `GCP_ERROR`), the Glue, REST, Paimon REST,
  S3 Tables and Unity catalogs, Iceberg's and Paimon's metadata paths;
  `DataLake::tryGetLocalDrivePath` (`ICatalog.cpp`) for `file:C:/...` table locations, and
  Iceberg's path resolver (`IcebergPath.cpp`), which takes `C:/x` as an absolute local path and
  `file:C:/x` as a file URI;
  UTF-8 archive names in `LibArchiveReader`/`Writer`; `DatabaseMySQL`'s disk paths.
- Keeper (`src/Coordination`, `src/Server/KeeperTCPHandler.cpp`), which upstream does not build
  for Windows: UTF-8 paths, the changelog directory sync through `platformOpenDirectory` and
  `platformFDataSync`, znode paths joined with `zkutil::joinZooKeeperPath`, the streaming
  snapshot loader instead of `mmap`, and the TCP handler's response signal through a `WakeupFd`
  and a counter instead of a pipe.

## Fixes to offer upstream

The 8-byte rows of skip-index and text-index marks, Poco `Glob` from the wildcard-free
prefix, `gmtime_r`, and the Windows build of what upstream leaves off (the libraries above,
the S3, Azure and data lake code).
