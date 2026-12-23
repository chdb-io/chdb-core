/* The POSIX functions the C API tests use and MinGW-w64 lacks, for their Windows builds
 * (chdb/build/test_windows_libchdb.sh). MinGW-w64 itself has pthread, unistd.h, dirent.h and usleep. */

#pragma once

#undef _WIN32_WINNT
#define _WIN32_WINNT 0x0A00 /* Windows 10, the oldest version chDB supports */

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <tlhelp32.h>

#include <direct.h>
#include <io.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The tests put paths into SQL string literals, where a backslash starts an escape sequence. */
static inline char * with_slashes(char * path)
{
    for (char * p = path; p && *p; ++p)
        if (*p == '\\')
            *p = '/';
    return path;
}

/* Unlike POSIX, returns a directory under %TEMP%, in a static buffer, and leaves `pattern` alone:
 * the tests' patterns start with /tmp, which Windows does not have. */
static inline char * mkdtemp(char * pattern)
{
    static char path[MAX_PATH + 64];
    char temp[MAX_PATH + 1];
    const char * name = strrchr(pattern, '/');
    if (!GetTempPathA(sizeof(temp), temp))
        return NULL;
    snprintf(path, sizeof(path), "%s%s", temp, name ? name + 1 : pattern);
    return _mktemp_s(path, strlen(path) + 1) == 0 && _mkdir(path) == 0 ? with_slashes(path) : NULL;
}

#define mkdir(path, mode) _mkdir(path)
#define getcwd(buffer, size) with_slashes(_getcwd((buffer), (int)(size)))

static inline void remove_tree(const char * path)
{
    char cmd[MAX_PATH + 64];
    snprintf(cmd, sizeof(cmd), "rmdir /s /q \"%s\"", path);
    (void)!system(cmd);
}

static inline int setenv(const char * name, const char * value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, value);
}

static inline int unsetenv(const char * name) { return _putenv_s(name, ""); }

#define RTLD_LAZY 0
#define RTLD_NOW 0
#define RTLD_LOCAL 0
#define RTLD_DEFAULT NULL

static inline void * dlopen(const char * path, int flags)
{
    (void)flags;
    return (void *)LoadLibraryA(path);
}

static inline void * dlsym(void * handle, const char * name)
{
    return (void *)GetProcAddress(handle ? (HMODULE)handle : GetModuleHandleA(NULL), name);
}

static inline int dlclose(void * handle) { return FreeLibrary((HMODULE)handle) ? 0 : -1; }

static inline const char * dlerror(void)
{
    static char message[64];
    snprintf(message, sizeof(message), "Windows error %lu", GetLastError());
    return message;
}

/* Runs `self` again with up to three arguments and returns its exit code, or -1 when it could not be
 * started or did not end within a minute. A crash gives the exception code (0xC0000005, ...), a hang -1.
 * What the child writes to stderr goes to `err`, unless that is NULL. */
static inline int run_self(const char * self, const char * a, const char * b, const char * c, char * err, size_t err_size)
{
    char cmd[4 * MAX_PATH];
    char temp[MAX_PATH + 1];
    char err_path[MAX_PATH + 1];
    snprintf(cmd, sizeof(cmd), "\"%s\" %s \"%s\" %s", self, a, b ? b : "", c ? c : "");

    if (!GetTempPathA(sizeof(temp), temp) || !GetTempFileNameA(temp, "chd", 0, err_path))
        return -1;
    SECURITY_ATTRIBUTES inherit = {sizeof(inherit), NULL, TRUE};
    HANDLE err_file = CreateFileA(err_path, GENERIC_WRITE, FILE_SHARE_READ, &inherit, CREATE_ALWAYS, 0, NULL);

    STARTUPINFOA start = {0};
    start.cb = sizeof(start);
    start.dwFlags = STARTF_USESTDHANDLES;
    start.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
    start.hStdOutput = GetStdHandle(STD_OUTPUT_HANDLE);
    start.hStdError = err_file;
    PROCESS_INFORMATION process;
    DWORD exit_code = (DWORD)-1;
    if (CreateProcessA(NULL, cmd, NULL, NULL, TRUE, 0, NULL, NULL, &start, &process))
    {
        if (WaitForSingleObject(process.hProcess, 60 * 1000) == WAIT_OBJECT_0)
            GetExitCodeProcess(process.hProcess, &exit_code);
        else
            TerminateProcess(process.hProcess, 1);
        CloseHandle(process.hThread);
        CloseHandle(process.hProcess);
    }
    CloseHandle(err_file);

    if (err)
    {
        FILE * f = fopen(err_path, "rb");
        size_t n = f ? fread(err, 1, err_size - 1, f) : 0;
        err[n] = '\0';
        if (f)
            fclose(f);
    }
    DeleteFileA(err_path);
    return (int)exit_code;
}

/* Calls `visit` with a handle to every thread of this process and its name, "" when it has none, and
 * returns the number of threads. */
static inline int for_each_thread(void (*visit)(HANDLE thread, DWORD id, const wchar_t * name, void * arg), void * arg)
{
    /* Looked up because older mingw-w64 headers do not declare it. */
    HRESULT(WINAPI * get_name)(HANDLE, PWSTR *) = (HRESULT(WINAPI *)(HANDLE, PWSTR *))(void *)GetProcAddress(
        GetModuleHandleW(L"kernelbase.dll"), "GetThreadDescription");
    HANDLE snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
    THREADENTRY32 entry = {0};
    int total = 0;
    if (snapshot == INVALID_HANDLE_VALUE)
        return -1;
    entry.dwSize = sizeof(entry);
    for (BOOL ok = Thread32First(snapshot, &entry); ok; ok = Thread32Next(snapshot, &entry))
    {
        if (entry.th32OwnerProcessID != GetCurrentProcessId())
            continue;
        HANDLE thread = OpenThread(THREAD_QUERY_INFORMATION | THREAD_QUERY_LIMITED_INFORMATION, FALSE, entry.th32ThreadID);
        if (!thread)
            continue; /* it ended after the snapshot */
        ++total;
        PWSTR name = NULL;
        int named = get_name && SUCCEEDED(get_name(thread, &name));
        visit(thread, entry.th32ThreadID, named ? name : L"", arg);
        if (named)
            LocalFree(name);
        CloseHandle(thread);
    }
    CloseHandle(snapshot);
    return total;
}
