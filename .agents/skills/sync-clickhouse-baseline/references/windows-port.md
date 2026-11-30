# Windows port (ClickHouse PR #112824)

chdb-core carries ClickHouse PR #112824 ("Cross-compile ClickHouse for Windows")
before upstream has merged it. `UPSTREAM_WINDOWS_PR` holds the PR number and the PR
head the tree matches, for the code `UPSTREAM_COMMIT` has; PR hunks for newer master
code are not taken yet.

The PR came in through `Import ClickHouse PR #112824: cross-compile for Windows`,
merges of main that took the PR's file where master had not changed it, and
`Bring over ClickHouse PR #112824's Windows fixes for the merged master code`.
chDB's own Windows work is in separate commits. The Windows build and tests are
`.github/workflows/build_windows_x86_wheels.yml`, which also runs on sync pull
requests.

## While the PR is open

- In files the PR changes, keep its Windows code (`OS_WINDOWS` branches,
  `pathFromString`/`pathToGenericString`, `joinZooKeeperPath`,
  `appendObjectStorageKeySegment`, `PlatformFileIO`), and give new upstream code in
  those files the same treatment where the Windows build needs it.
- Take the PR's own resolution where it has one. Fetch its current head (git fetches
  `refs/pull/112824/head` into the sync's ClickHouse clone without a token) and the
  master commit it last merged, their merge base. A file the PR changes that carries no
  chDB change (before the sync it equals the PR's file at the head in
  `UPSTREAM_WINDOWS_PR`) and that is the same at the sync target as at that master commit
  is, at the new head, the target's file with the Windows changes: take it, conflicted or
  not. This also brings the PR's Windows fixes for new master code, which the sync's
  Linux build cannot catch. Merge the other files by hand, then set `UPSTREAM_WINDOWS_PR`
  to the new head.

## When the PR is merged

Its changes reach main through a daily sync. In that sync:

1. Files only the PR changed: take upstream's file.
2. Files chDB also changed (below): take upstream's file and re-apply chDB's change.
3. Diff the PR's files against upstream: only the differences below may remain.
   Then delete `UPSTREAM_WINDOWS_PR` and the "While the PR is open" section.

## Intentional differences from the PR

- Not imported: its `.github/`, `ci/`, `docs/`, `tests/` and `utils/` files (path
  rules); `programs/server/FilesystemIsolationPaths.cpp` and
  `src/Storages/MergeTree/checkDataPart.cpp`, whose edited code chDB lacks; its
  `programs/CMakeLists.txt` hunks for programs chDB removed.
- `src/Client/ReplxxLineReader.h`: the PR's later `canRenderTo()` is not taken;
  `ClientBase.cpp` keeps the import's equivalent check.
- `contrib/thrift-cmake/CMakeLists.txt`: chDB's Windows handling, not the PR's.
- `contrib/libcxxabi-cmake`: `getentropy_windows.h` is force-included into chDB's
  `cxa_thread_atexit_chdb.cpp`.
- The import commit's message lists PR hunks for code main did not have.

## chDB changes inside the PR's files

- `CMakeLists.txt`, `programs/CMakeLists.txt`: the `_chdb.pyd` module target
  (`python3.lib`, `.def` exports, DLL entry point); no
  `--unresolved-symbols=ignore-all` on Windows.
- `cmake/target.cmake`: `ARROW_STATIC`, `PARQUET_STATIC`, `UTF8PROC_STATIC`;
  libfiu and libarchive not forced off.
- `cmake/windows/toolchain-x86_64.cmake`: `MINGW_SYSROOT` reaches `try_compile`.
- `contrib/libcxx-cmake`, `libcxxabi-cmake`, `libunwind-cmake`: the runtime is not
  exported from each DLL.
- `contrib/libarchive-cmake`: the Windows build.
- `programs/local/LocalServer.cpp`: Winsock start-up; no deadly-signal handlers.
- `src/Common/Config/getLocalConfigPath.cpp`: no `/etc/clickhouse-local/config`.
- `src/Client/ClientBase.cpp`: the stdin probe without `O_NONBLOCK`.
- `base/base/time.h`: `gmtime_r`.
- `src/Interpreters/Context.cpp`: UTF-8 paths for user-defined SQL objects.
- `src/Databases/DataLake/ICatalog.cpp`: `tryGetLocalDrivePath`, for `file:C:/...` table
  locations.

## Fixes to offer upstream

The 8-byte row count in skip-index and text-index marks, Poco `Glob` from the
wildcard-free prefix (8.3 names), time zone names with `/`, `gmtime_r`, and the S3 and Azure
Windows build (`contrib/aws-cmake`, `contrib/azure-cmake`, the S3 and Azure code's key joins),
which the PR leaves off.
