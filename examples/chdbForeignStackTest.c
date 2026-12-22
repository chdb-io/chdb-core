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
 * a stack switched to with swapcontext() (on Windows, on a fiber), and that the
 * connection keeps working back on the thread's own stack.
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
static void * g_thread_fiber;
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
static void WINAPI fiber_main(void * arg)
{
    (void)arg;
    on_switched_stack();
    SwitchToFiber(g_thread_fiber);
}
#endif

int main(void)
{
#if defined(_WIN32)
    g_thread_fiber = ConvertThreadToFiber(NULL);
    void * fiber = CreateFiberEx(0, STACK_SIZE, 0, fiber_main, NULL);
    CHECK(g_thread_fiber && fiber, "create a fiber");
    if (!g_thread_fiber || !fiber)
    {
        fprintf(stderr, "FAIL: cannot set up a stack to switch to\n");
        return 1;
    }
    SwitchToFiber(fiber);
#else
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
#endif

    if (g_conn)
    {
        check_query("SELECT 1 + 1", "2\n", "thread stack");
        chdb_close_conn(g_conn);
    }
#if defined(_WIN32)
    DeleteFiber(fiber);
#else
    free(stack);
#endif

    if (g_failed)
    {
        fprintf(stderr, "FAIL\n");
        return 1;
    }
    printf("PASS\n");
    return 0;
}
