/**
 * chdbShutdownTest.c
 *
 * chdb_shutdown() contract: once it returns, chDB has no thread of its own left
 * running, so a host is free to run its own exit sequence (global destructors, a
 * finalizing runtime, a sanitizer exit handler) without racing the engine.
 *
 * Verifies:
 *   1. A query starts engine thread-pool threads, and they are still running
 *      after every connection is closed — closing connections is not a shutdown.
 *      The queries include a MergeTree table, whose background executors run
 *      their own pool threads that chdb_shutdown() has to stop as well.
 *   2. chdb_shutdown() refuses to run while a connection is still open, and
 *      leaves the engine untouched when it refuses.
 *   3. Once the last connection is closed chdb_shutdown() succeeds and zero engine
 *      threads remain — raced by several threads at once, because the one real
 *      transition a process gets is the only chance to exercise the contention.
 *      On Linux the process is then down to its main thread: the engine's jemalloc
 *      background threads, which carry no name of their own, used to survive, and a
 *      host unloading the library afterwards crashed in them.
 *   4. A further chdb_shutdown() is a successful no-op.
 *   5. chdb_connect() after a shutdown fails instead of handing back a connection
 *      on a dead engine.
 *
 * Build (against an already-built libchdb.so):
 *   clang examples/chdbShutdownTest.c -I./programs/local \
 *         -L. -lchdb -o examples/chdbShutdownTest
 *   LD_LIBRARY_PATH=. ./examples/chdbShutdownTest
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "chdb.h"

#include <pthread.h>

#if defined(_WIN32)
#    include "windows_compat.h"
#elif defined(__APPLE__)
#    include <mach/mach.h>
#else
#    include <dirent.h>
#endif

/* Name every thread of a ClickHouse thread pool carries while idle. */
#define POOL_THREAD_NAME "ThreadPool"

static int g_failed_assertions = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (!(cond)) {                                                     \
            fprintf(stderr, "  ASSERT FAIL: %s (%s:%d)\n",                 \
                    (msg), __FILE__, __LINE__);                            \
            g_failed_assertions += 1;                                      \
        }                                                                  \
    } while (0)

/* Number of live threads named POOL_THREAD_NAME — the assertions are on this.
 * The out-param reports the process-wide thread count so a failure says how far
 * off the process is; it is not asserted on, because it also counts this test's
 * own threads, and a joined pthread can still be visible for a moment while it
 * finishes exiting. */
#if defined(_WIN32)
static void count_if_pool_thread(HANDLE thread, DWORD id, const wchar_t * name, void * arg)
{
    (void)thread;
    (void)id;
    if (wcscmp(name, L"" POOL_THREAD_NAME) == 0)
        ++*(int *)arg;
}

static int count_pool_threads(int * total_out)
{
    int pool = 0;
    *total_out = for_each_thread(count_if_pool_thread, &pool);
    return *total_out < 0 ? -1 : pool;
}
#elif defined(__APPLE__)
static int count_pool_threads(int * total_out)
{
    thread_act_array_t threads;
    mach_msg_type_number_t count = 0;
    int pool = 0;

    if (task_threads(mach_task_self(), &threads, &count) != KERN_SUCCESS) {
        fprintf(stderr, "  task_threads() failed\n");
        *total_out = -1;
        return -1;
    }

    for (mach_msg_type_number_t i = 0; i < count; ++i) {
        pthread_t handle = pthread_from_mach_thread_np(threads[i]);
        char name[64] = "";
        if (handle && pthread_getname_np(handle, name, sizeof(name)) == 0
            && strcmp(name, POOL_THREAD_NAME) == 0)
            pool += 1;
        mach_port_deallocate(mach_task_self(), threads[i]);
    }
    vm_deallocate(mach_task_self(), (vm_address_t)threads, count * sizeof(thread_t));

    *total_out = (int)count;
    return pool;
}
#else
static int count_pool_threads(int * total_out)
{
    DIR * dir = opendir("/proc/self/task");
    struct dirent * entry;
    int pool = 0;
    int total = 0;

    if (!dir) {
        fprintf(stderr, "  cannot open /proc/self/task\n");
        *total_out = -1;
        return -1;
    }

    while ((entry = readdir(dir)) != NULL) {
        char path[320];
        char name[64] = "";
        FILE * comm;

        if (entry->d_name[0] == '.')
            continue;
        total += 1;

        snprintf(path, sizeof(path), "/proc/self/task/%s/comm", entry->d_name);
        comm = fopen(path, "r");
        if (!comm)
            continue;
        if (fgets(name, sizeof(name), comm)) {
            char * newline = strchr(name, '\n');
            if (newline)
                *newline = '\0';
            if (strcmp(name, POOL_THREAD_NAME) == 0)
                pool += 1;
        }
        fclose(comm);
    }
    closedir(dir);

    *total_out = total;
    return pool;
}
#endif

/* Prints the pool thread count and returns it, so an assertion checks the value that was printed. */
static int report(const char * tag)
{
    int total = 0;
    int pool = count_pool_threads(&total);
    printf("  %-24s pool threads: %d, total threads: %d\n", tag, pool, total);
    return pool;
}

/* Calls chdb_shutdown() and reports the state through the thread's argument. */
static void * shutdown_thread(void * arg)
{
    *(chdb_state *)arg = chdb_shutdown();
    return NULL;
}

int main(void)
{
    /* Logging to the console, which chDB also turns on by itself in a terminal, has a thread of its own. */
    char * argv[] = {(char *)"chdb", (char *)"--path=:memory:", (char *)"--logger.console=1", (char *)"--logger.level=fatal", NULL};
    const int args = 4;
    chdb_connection * conn = NULL;
    chdb_result * res = NULL;
    const char * err = NULL;
    int pool_after_query = 0;
    int pool_after_close = 0;
    int pool_after_shutdown = 0;
    int total = 0;
    chdb_state state;

    printf("=== chdb_shutdown() ===\n");
    report("before connect");

    conn = chdb_connect(args, argv);
    CHECK(conn != NULL, "chdb_connect succeeds");
    if (!conn)
        return 1;

    res = chdb_query(*conn, "SELECT count() FROM numbers(1000000)", "CSV");
    err = chdb_result_error(res);
    CHECK(err == NULL, "query succeeds");
    if (err)
        fprintf(stderr, "  query error: %s\n", err);
    chdb_destroy_query_result(res);

    /* A MergeTree table starts the MergeTree background executors. Their idle
     * workers used to survive every connection being closed, which kept
     * chdb_shutdown() from joining the global pool. */
    res = chdb_query(*conn, "CREATE TABLE IF NOT EXISTS shutdown_mt (x UInt64) ENGINE = MergeTree ORDER BY x", "CSV");
    err = chdb_result_error(res);
    CHECK(err == NULL, "creating a MergeTree table succeeds");
    if (err)
        fprintf(stderr, "  query error: %s\n", err);
    chdb_destroy_query_result(res);

    res = chdb_query(*conn, "INSERT INTO shutdown_mt SELECT number FROM numbers(1000)", "CSV");
    err = chdb_result_error(res);
    CHECK(err == NULL, "inserting into the MergeTree table succeeds");
    if (err)
        fprintf(stderr, "  query error: %s\n", err);
    chdb_destroy_query_result(res);

    pool_after_query = report("after query");
    CHECK(pool_after_query > 0, "a query starts engine thread-pool threads");

    /* 2. Refuses to run while a connection is open, and changes nothing. */
    state = chdb_shutdown();
    CHECK(state == CHDBError, "chdb_shutdown fails while a connection is open");
    /* Not compared with pool_after_query: a pool thread is named POOL_THREAD_NAME only while
     * idle, so the count moves whenever a background job runs. A real shutdown takes it to 0. */
    CHECK(report("after refused shutdown") > 0,
          "a refused chdb_shutdown leaves the engine threads running");

    /* The connection still works after the refusal. */
    res = chdb_query(*conn, "SELECT 1", "CSV");
    CHECK(chdb_result_error(res) == NULL, "connection still usable after a refused shutdown");
    chdb_destroy_query_result(res);

    /* 1. Closing every connection is not a shutdown. */
    chdb_close_conn(conn);
    pool_after_close = report("after close_conn");
    CHECK(pool_after_close > 0, "closing every connection leaves the engine threads running");

    /* 3. Now it stops the engine — and the only real transition this process gets
     * is the one being raced, so the racers actually contend for beginShutdown()
     * and the joins rather than returning through the already-stopped fast path. */
    {
        enum { RACERS = 4 };
        pthread_t racers[RACERS];
        chdb_state states[RACERS];
        int started = 0;
        int i;

        for (i = 0; i < RACERS; ++i) {
            states[i] = CHDBError;
            if (pthread_create(&racers[i], NULL, shutdown_thread, &states[i]) != 0) {
                CHECK(0, "pthread_create for the concurrent shutdown");
                break;
            }
            started += 1;
        }
        for (i = 0; i < started; ++i) {
            pthread_join(racers[i], NULL);
            CHECK(states[i] == CHDBSuccess, "every concurrent chdb_shutdown reports success");
        }
        CHECK(started == RACERS, "all racers started");
    }
    pool_after_shutdown = report("after chdb_shutdown");
    CHECK(pool_after_shutdown == 0, "no engine thread survives chdb_shutdown");
#if !defined(__APPLE__) && !defined(_WIN32)
    /* The racers are joined, but a joined thread can stay visible for a moment. Not on Windows,
     * where the system's own thread pool threads (its loader and sockets use them) come and go. */
    for (int i = 0; i < 100 && (count_pool_threads(&total), total) != 1; ++i) {
        struct timespec pause = {0, 20 * 1000 * 1000};
        nanosleep(&pause, NULL);
    }
    CHECK(total == 1, "no thread but the main one survives chdb_shutdown");
#endif

    /* 4. Idempotent. */
    state = chdb_shutdown();
    CHECK(state == CHDBSuccess, "a further chdb_shutdown is a successful no-op");
    CHECK(count_pool_threads(&total) == 0, "still no engine thread after the further call");

    /* 5. The engine stays closed. */
    conn = chdb_connect(args, argv);
    CHECK(conn == NULL, "chdb_connect fails once the engine is shut down");
    if (conn)
        chdb_close_conn(conn);

    if (g_failed_assertions == 0) {
        printf("PASS\n");
        return 0;
    }
    fprintf(stderr, "FAIL: %d assertion(s)\n", g_failed_assertions);
    return 1;
}
