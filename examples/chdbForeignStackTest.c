/**
 * chdbForeignStackTest.c
 *
 * chDB called on a stack that its thread does not know about. Julia tasks, Ruby
 * fibers and other coroutines run on memory of their own, outside the stack bounds
 * pthread reports for the thread. ClickHouse's checkStackSize() measured the frame
 * address against those bounds, so every call made there failed with "Stack size
 * too large", chdb_connect included.
 *
 * Verifies that the first connection, which starts the engine, and queries work on
 * a stack switched to with swapcontext(), and that the connection keeps working
 * back on the thread's own stack.
 *
 * On Windows the switched stack is a fiber, once as Windows sets it up and once as
 * Julia tasks and Ruby fibers do, which do not tell Windows where their stack ends.
 * chDB then cached limits that enclosed both stacks, and it was the thread's own
 * stack that failed afterwards.
 *
 * Build (against an already-built libchdb.so):
 *   clang examples/chdbForeignStackTest.c -I./programs/local -L. -lchdb -o examples/chdbForeignStackTest
 *   LD_LIBRARY_PATH=. ./examples/chdbForeignStackTest
 */

#if defined(__APPLE__)
/* macOS declares the ucontext functions only for X/Open. */
#    define _XOPEN_SOURCE 600
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if defined(_WIN32)
#    include <windows.h>
#else
#    include <ucontext.h>
#endif

#include "chdb.h"

#define STACK_SIZE (8 * 1024 * 1024)

static int g_failed = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (!(cond)) {                                                     \
            fprintf(stderr, "  ASSERT FAIL: %s (%s:%d)\n",                 \
                    (msg), __FILE__, __LINE__);                            \
            g_failed = 1;                                                  \
        }                                                                  \
    } while (0)

#if defined(_WIN32)
/* The TEB's DeallocationStack, the lowest address of the thread's stack. */
#    define TEB_DEALLOCATION_STACK 0x1478
static void * g_thread_fiber;
static unsigned long long g_thread_deallocation_stack;
#else
static ucontext_t g_thread_context;
static ucontext_t g_switched_context;
#endif
static chdb_connection * g_conn = NULL;

static void check_query(const char * sql, const char * expected, const char * where)
{
    chdb_result * r = chdb_query(*g_conn, sql, "CSV");
    const char * error = r ? chdb_result_error(r) : "no result";
    char msg[512];
    snprintf(msg, sizeof(msg), "%s: %s: no error (%s)", where, sql, error ? error : "");
    CHECK(r && !error, msg);
    if (r && !error)
    {
        size_t length = chdb_result_length(r);
        snprintf(msg, sizeof(msg), "%s: %s: returns %s", where, sql, expected);
        CHECK(length == strlen(expected) && memcmp(chdb_result_buffer(r), expected, length) == 0, msg);
    }
    if (r)
        chdb_destroy_query_result(r);
}

/* Runs on the switched stack and returns to the thread's stack when it ends. */
static void on_switched_stack(void)
{
#if !defined(_WIN32)
    char frame;
    char * stack = (char *)g_switched_context.uc_stack.ss_sp;
    CHECK(&frame >= stack && &frame < stack + STACK_SIZE, "runs on the switched stack");
#endif

    char * argv[] = {"clickhouse"};
    g_conn = chdb_connect(1, argv);
    CHECK(g_conn != NULL, "connect on the switched stack");
    if (!g_conn)
        return;
    check_query("SELECT sum(number) FROM numbers(1000)", "499500\n", "switched stack");
    check_query("SELECT count() FROM (SELECT number % 7 AS k FROM numbers(100000) GROUP BY k)", "7\n", "switched stack");
}

#if defined(_WIN32)
static void WINAPI fiber_main(void * like_julia)
{
    unsigned long long own = __readgsqword(TEB_DEALLOCATION_STACK);
    if (like_julia)
        __writegsqword(TEB_DEALLOCATION_STACK, g_thread_deallocation_stack);
    on_switched_stack();
    __writegsqword(TEB_DEALLOCATION_STACK, own);
    SwitchToFiber(g_thread_fiber);
}

/* chDB caches the limits of a thread's stack, so each kind of fiber gets a thread of its own. */
static DWORD WINAPI run_on_fiber(void * like_julia)
{
    g_thread_fiber = ConvertThreadToFiber(NULL);
    g_thread_deallocation_stack = __readgsqword(TEB_DEALLOCATION_STACK);
    /* All of the stack is committed: Windows does not grow one whose lower end it does not know. */
    void * fiber = CreateFiberEx(STACK_SIZE - 64 * 1024, STACK_SIZE, 0, fiber_main, like_julia);
    CHECK(g_thread_fiber && fiber, "create a fiber");
    if (!g_thread_fiber || !fiber)
        return 1;
    SwitchToFiber(fiber);
    if (g_conn)
    {
        check_query("SELECT 1 + 1", "2\n", "thread stack");
        chdb_close_conn(g_conn);
        g_conn = NULL;
    }
    DeleteFiber(fiber);
    return 0;
}

int main(void)
{
    for (int like_julia = 0; like_julia < 2; ++like_julia)
    {
        HANDLE thread = CreateThread(NULL, 0, run_on_fiber, like_julia ? &g_thread_fiber : NULL, 0, NULL);
        WaitForSingleObject(thread, INFINITE);
        CloseHandle(thread);
    }
    printf(g_failed ? "FAIL\n" : "PASS\n");
    return g_failed;
}
#else

int main(void)
{
    void * stack = malloc(STACK_SIZE);
    CHECK(stack != NULL, "allocate a stack");
    if (!stack || getcontext(&g_switched_context) != 0)
    {
        fprintf(stderr, "FAIL: cannot set up a stack to switch to\n");
        return 1;
    }
    g_switched_context.uc_stack.ss_sp = stack;
    g_switched_context.uc_stack.ss_size = STACK_SIZE;
    g_switched_context.uc_link = &g_thread_context;
    makecontext(&g_switched_context, on_switched_stack, 0);
    CHECK(swapcontext(&g_thread_context, &g_switched_context) == 0, "switch stacks");

    if (g_conn)
    {
        check_query("SELECT 1 + 1", "2\n", "thread stack");
        chdb_close_conn(g_conn);
    }
    free(stack);

    if (g_failed)
    {
        fprintf(stderr, "FAIL\n");
        return 1;
    }
    printf("PASS\n");
    return 0;
}
#endif
