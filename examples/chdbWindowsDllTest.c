/**
 * chdbWindowsDllTest.c
 *
 * What only libchdb.dll has to get right (Windows only):
 *   1. It loads with LoadLibrary, without an import library, and unloads again when it was not used.
 *   2. The threads the engine starts have an 8 MiB stack whatever the program was linked with
 *      (programs/local/WindowsThreadStack.c); they used to get the program's size, 1 MiB by default.
 *   3. Parsing and analysis run on the caller's stack: queries of realistic complexity work on 1 MiB,
 *      the default of MSVC, .NET and Java. chdb/build/test_windows_libchdb.sh links this test with it.
 *   4. A --path in UTF-8 with characters outside the system code page is created, and read again.
 *   5. After chdb_shutdown() the DLL can be freed, and the process ends normally.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "windows_compat.h"

#include "chdb.h"

/* From winternl.h's undocumented tail: where a thread's stack reservation begins. */
#define TEB_DEALLOCATION_STACK 0x1478

#define FUNCTIONS(X) \
    X(chdb_version) X(chdb_connect) X(chdb_close_conn) X(chdb_query) X(chdb_result_buffer) X(chdb_result_length) \
    X(chdb_result_error) X(chdb_destroy_query_result) X(chdb_shutdown)
#define DECLARE(name) static __typeof__(&name) p_##name;
FUNCTIONS(DECLARE)

static int g_failed = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (cond)                                                          \
            printf("  ok   %s\n", (msg));                                  \
        else {                                                             \
            printf("  FAIL %s (%s:%d)\n", (msg), __FILE__, __LINE__);      \
            g_failed += 1;                                                 \
        }                                                                  \
    } while (0)

static HMODULE load(void)
{
    HMODULE dll = LoadLibraryW(L"libchdb.dll");
    if (!dll)
    {
        printf("  LoadLibrary failed: %lu\n", GetLastError());
        return NULL;
    }
#define RESOLVE(name) \
    p_##name = (__typeof__(p_##name))(void *)GetProcAddress(dll, #name); \
    if (!p_##name) \
        return NULL;
    FUNCTIONS(RESOLVE)
    return dll;
}

static int query_is(chdb_connection conn, const char * sql, const char * expected)
{
    chdb_result * r = p_chdb_query(conn, sql, "TSV");
    const char * error = p_chdb_result_error(r);
    size_t len = error ? 0 : p_chdb_result_length(r);
    int ok = !error && len == strlen(expected) && memcmp(p_chdb_result_buffer(r), expected, len) == 0;
    if (!ok)
        printf("  %s\n    -> %.*s%s\n", sql, (int)len, len ? p_chdb_result_buffer(r) : "", error ? error : "");
    p_chdb_destroy_query_result(r);
    return ok;
}

struct stack_sizes
{
    int threads;
    int smaller; /* than 8 MiB */
};

typedef LONG(WINAPI * query_information_thread)(HANDLE, int, void *, ULONG, ULONG *);

static void check_stack(HANDLE thread, DWORD id, const wchar_t * name, void * arg)
{
    struct { LONG status; void * teb; void * process; void * unique_thread; ULONG_PTR affinity; LONG priority; LONG base; } info;
    query_information_thread query
        = (query_information_thread)(void *)GetProcAddress(GetModuleHandleW(L"ntdll.dll"), "NtQueryInformationThread");
    struct stack_sizes * sizes = arg;

    /* Only the engine's threads, which have names: the system has threads of its own. */
    if (id != GetCurrentThreadId() && name[0] && query(thread, 0 /* ThreadBasicInformation */, &info, sizeof(info), NULL) == 0)
    {
        const char * base = ((NT_TIB *)info.teb)->StackBase;
        const char * bottom = *(const char **)((char *)info.teb + TEB_DEALLOCATION_STACK);
        ++sizes->threads;
        if (base - bottom < 8 * 1024 * 1024)
        {
            printf("  thread \"%ls\" has a stack of %lld KiB\n", name, (long long)(base - bottom) / 1024);
            ++sizes->smaller;
        }
    }
}

/* Subqueries, joins, CTEs and window functions, as an application or an ORM would send them. */
static const char * COMPLEX_QUERY
    = "WITH orders AS (SELECT number AS id, number % 100 AS customer, toDate('2024-01-01') + number % 365 AS day, "
      "  round(number * 1.37 % 500, 2) AS amount FROM numbers(20000)), "
      "monthly AS (SELECT customer, toStartOfMonth(day) AS month, sum(amount) AS total, count() AS n FROM orders "
      "  GROUP BY customer, month HAVING n > 1), "
      "ranked AS (SELECT *, row_number() OVER (PARTITION BY month ORDER BY total DESC, customer) AS place, "
      "  lagInFrame(total) OVER (PARTITION BY customer ORDER BY month) AS previous FROM monthly) "
      "SELECT count() > 0 AND countIf(place = 1) = 12 FROM ("
      "  SELECT r.month, r.customer, r.total, r.place, c.name, if(r.previous = 0, NULL, r.total / r.previous - 1) AS growth "
      "  FROM ranked AS r "
      "  INNER JOIN (SELECT number AS customer, concat('customer-', toString(number)) AS name FROM numbers(100)) AS c USING (customer) "
      "  LEFT JOIN (SELECT customer, max(day) AS last_day FROM orders WHERE amount > (SELECT avg(amount) FROM orders) GROUP BY customer) "
      "    AS l ON l.customer = r.customer "
      "  WHERE r.place <= 5 AND (c.name LIKE 'customer-%' OR c.name IN (SELECT 'x' UNION ALL SELECT 'y')) "
      "  ORDER BY r.month, r.place)";

int main(void)
{
    printf("test_load_and_free\n");
    HMODULE dll = load();
    CHECK(dll != NULL, "LoadLibrary finds libchdb.dll and its functions");
    if (!dll)
        return 1;
    printf("  chdb %s\n", p_chdb_version());
    CHECK(FreeLibrary(dll) && GetModuleHandleW(L"libchdb.dll") == NULL, "an unused libchdb.dll unloads");
    dll = load();
    CHECK(dll != NULL, "and loads again");
    if (!dll)
        return 1;

    printf("test_thread_stacks\n");
    ULONG_PTR low, high;
    GetCurrentThreadStackLimits(&low, &high);
    printf("  the main thread's stack: %llu KiB\n", (unsigned long long)(high - low) / 1024);
    char arg0[] = "chdb";
    /* The console log's thread, which chDB also starts by itself in a terminal, must not block FreeLibrary below. */
    char arg1[] = "--logger.console=1";
    char arg2[] = "--logger.level=fatal";
    char * memory_args[] = {arg0, arg1, arg2};
    chdb_connection * conn = p_chdb_connect(3, memory_args);
    CHECK(conn != NULL, "connects");
    if (!conn)
        return 1;
    CHECK(query_is(*conn, "SELECT count() FROM (SELECT number % 1000 AS k FROM numbers_mt(5000000) GROUP BY k)", "1000\n"),
          "a parallel query runs");
    struct stack_sizes sizes = {0, 0};
    for_each_thread(check_stack, &sizes);
    printf("  %d engine threads\n", sizes.threads);
    CHECK(sizes.threads > 0 && sizes.smaller == 0, "every engine thread has an 8 MiB stack");

    printf("test_complex_query_on_a_small_stack\n");
    CHECK(query_is(*conn, COMPLEX_QUERY, "1\n"), "a query with subqueries, joins and window functions");
    {
        /* chDB uses half of the stack: enough for about 34 levels, and an error, not a crash, beyond. */
        char sql[4096] = "SELECT 1 AS x";
        for (int i = 0; i < 20; ++i)
        {
            char wrapped[4096];
            snprintf(wrapped, sizeof(wrapped), "SELECT x FROM (%s)", sql);
            strcpy(sql, wrapped);
        }
        CHECK(query_is(*conn, sql, "1\n"), "20 nested subqueries");
    }
    p_chdb_close_conn(conn);

    printf("test_utf8_path\n");
    {
        char pattern[] = "/tmp/chdb_dll_XXXXXX";
        const char * dir = mkdtemp(pattern);
        char path[1024];
        snprintf(path, sizeof(path), "--path=%s/caf\xc3\xa9-\xe7\x8e\x8b\xe5\xb0\x8f\xe6\x98\x8e-\xd0\xb4\xd0\xb0\xd0\xbd\xd0\xbd\xd1\x8b\xd0\xb5", dir ? dir : ".");
        char * path_args[] = {arg0, path};
        conn = p_chdb_connect(2, path_args);
        CHECK(conn != NULL, "connects to a path with non-ASCII characters");
        if (conn)
        {
            CHECK(query_is(*conn, "CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x", ""), "creates a table there");
            CHECK(query_is(*conn, "INSERT INTO t SELECT number FROM numbers(1000)", ""), "inserts");
            p_chdb_close_conn(conn);
        }
        conn = p_chdb_connect(2, path_args);
        CHECK(conn && query_is(*conn, "SELECT count(), sum(x) FROM t", "1000\t499500\n"), "reads it back after reopening");
        if (conn)
            p_chdb_close_conn(conn);

        WCHAR wide[1024];
        MultiByteToWideChar(CP_UTF8, 0, path + strlen("--path="), -1, wide, 1024);
        CHECK(GetFileAttributesW(wide) != INVALID_FILE_ATTRIBUTES, "the directory has the name that was asked for");
        if (dir)
            remove_tree(dir);
    }

    printf("test_shutdown_and_free\n");
    CHECK(p_chdb_shutdown() == CHDBSuccess, "chdb_shutdown");
    CHECK(FreeLibrary(dll), "FreeLibrary after chdb_shutdown");
    printf("  libchdb.dll is %s\n", GetModuleHandleW(L"libchdb.dll") ? "still loaded" : "unloaded");

    printf("\n%s: %d failure(s)\n", g_failed ? "FAIL" : "PASS", g_failed);
    fflush(stdout);
    return g_failed ? 1 : 0;
}
