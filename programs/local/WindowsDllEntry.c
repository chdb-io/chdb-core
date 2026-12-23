/// chdb_spec: the entry point of chDB's DLLs on Windows, _chdb.pyd and libchdb.dll (see
/// programs/CMakeLists.txt).
///
/// When a process exits, Windows first terminates every thread but the exiting one and only then
/// detaches the DLLs; mingw-w64's DllMainCRTStartup then runs the module's C++ static destructors
/// and atexit functions. With the engine still running (an open connection, then os._exit, which
/// tests/run_all.py's workers use, or a C, Go or Rust program that returns from main without
/// closing its connections) those destructors wait for pool threads that no longer exist, and the
/// process never ends. POSIX _exit skips them, so do the same: on a process-terminating detach
/// (reserved != NULL) return without running the CRT's detach. A host that shuts the engine down
/// before it exits is not affected: its threads were alive then (Python's atexit does it, see
/// chdb_cleanup_at_exit), and the process frees the memory the skipped destructors would have.
/// FreeLibrary (reserved == NULL) and every other event go through the CRT as usual.

#include <windows.h>

BOOL WINAPI DllMainCRTStartup(HANDLE instance, DWORD reason, LPVOID reserved);
BOOL WINAPI chdbDllMainCRTStartup(HANDLE instance, DWORD reason, LPVOID reserved);

BOOL WINAPI chdbDllMainCRTStartup(HANDLE instance, DWORD reason, LPVOID reserved)
{
    if (reason == DLL_PROCESS_DETACH && reserved != NULL)
        return TRUE;
    return DllMainCRTStartup(instance, reason, reserved);
}
