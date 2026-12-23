/// chdb_spec: stack size of the threads that chDB's DLLs create on Windows (see programs/CMakeLists.txt).
///
/// A thread created without an explicit stack size gets the size in the PE header of the process's EXE;
/// the header of a DLL does not count. ClickHouse links clickhouse.exe with 8 MiB because the default,
/// 1 MiB, is too little for it (see cmake/windows/default_libs.cmake), but in a host process chDB's
/// threads would get whatever the host was linked with: 1 MiB for most programs, 2 MB for python.exe.
/// The two functions below replace _beginthreadex and CreateThread in the DLL (linker option --wrap),
/// so every thread the DLL creates without a size of its own, through pthread_create, std::thread or
/// the libraries it contains, gets the same 8 MiB.
///
/// STACK_SIZE_PARAM_IS_A_RESERVATION makes that the reserved address space; without the flag Windows
/// would commit all of it for every thread. The stacks of the host's own threads, which run the parser
/// and the analyzer, stay the host's choice; checkStackSize() reads the actual size.
///
/// The real functions are looked up by name: mingw-w64's import libraries reach them through the same
/// __imp_ pointers that --wrap redirects, so __real__beginthreadex would call the wrapper again.

#include <stdint.h>
#include <windows.h>

#define CHDB_THREAD_STACK_SIZE (8 * 1024 * 1024)

typedef unsigned(__stdcall * thread_function)(void *);
typedef uintptr_t(__cdecl * beginthreadex_function)(void *, unsigned, thread_function, void *, unsigned, unsigned *);
typedef HANDLE(WINAPI * create_thread_function)(LPSECURITY_ATTRIBUTES, SIZE_T, LPTHREAD_START_ROUTINE, LPVOID, DWORD, LPDWORD);

uintptr_t __cdecl __wrap__beginthreadex(
    void * security, unsigned stack_size, thread_function start, void * arg, unsigned flags, unsigned * thread_id);
HANDLE WINAPI __wrap_CreateThread(
    LPSECURITY_ATTRIBUTES security, SIZE_T stack_size, LPTHREAD_START_ROUTINE start, LPVOID arg, DWORD flags, LPDWORD thread_id);

uintptr_t __cdecl __wrap__beginthreadex(
    void * security, unsigned stack_size, thread_function start, void * arg, unsigned flags, unsigned * thread_id)
{
    beginthreadex_function real
        = (beginthreadex_function)(void *)GetProcAddress(GetModuleHandleW(L"ucrtbase.dll"), "_beginthreadex");
    if (stack_size == 0)
    {
        stack_size = CHDB_THREAD_STACK_SIZE;
        flags |= STACK_SIZE_PARAM_IS_A_RESERVATION;
    }
    return real(security, stack_size, start, arg, flags, thread_id);
}

HANDLE WINAPI __wrap_CreateThread(
    LPSECURITY_ATTRIBUTES security, SIZE_T stack_size, LPTHREAD_START_ROUTINE start, LPVOID arg, DWORD flags, LPDWORD thread_id)
{
    create_thread_function real
        = (create_thread_function)(void *)GetProcAddress(GetModuleHandleW(L"kernel32.dll"), "CreateThread");
    if (stack_size == 0)
    {
        stack_size = CHDB_THREAD_STACK_SIZE;
        flags |= STACK_SIZE_PARAM_IS_A_RESERVATION;
    }
    return real(security, stack_size, start, arg, flags, thread_id);
}
