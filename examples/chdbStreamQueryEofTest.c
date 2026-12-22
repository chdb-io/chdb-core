/**
 * chdbStreamQueryEofTest.c
 *
 * End-of-stream semantics for streaming queries (chdb_stream_query /
 * chdb_stream_fetch_result).
 *
 * Verifies:
 *   1. Natural end of stream: the final fetch returns an empty result with
 *      no error, after exact row accounting.
 *   2. Fetch after natural EOF is idempotent and non-error: every further
 *      fetch returns a fresh empty result (read(2)-style EOF), so pull-style
 *      consumers may safely over-fetch.
 *   3. The exhausted handle stays inert once a NEW stream is opened on the
 *      same connection: fetching the old handle still returns empty and does
 *      not disturb the active stream.
 *   4. Cancel keeps its semantics: fetch after chdb_stream_cancel_query()
 *      returns an error result.
 *   5. A mid-stream execution error surfaces on a fetch as an error result;
 *      only NATURAL end-of-stream is idempotent — fetching again after an
 *      error still errors.
 *   6. The legacy local_result_v2 streaming API (query_conn_streaming /
 *      chdb_streaming_fetch_result) has the same idempotent-EOF behavior.
 *   7. A query without rows still streams what its format writes for one, as
 *      the names of the columns, and the totals follow the last rows.
 *
 * Build (against an already-built libchdb.so):
 *   clang examples/chdbStreamQueryEofTest.c -I./programs/local \
 *         -L. -lchdb -o examples/chdbStreamQueryEofTest
 *   LD_LIBRARY_PATH=. ./examples/chdbStreamQueryEofTest
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <inttypes.h>

#include "chdb.h"

static int g_failed_assertions = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (!(cond)) {                                                     \
            fprintf(stderr, "  ASSERT FAIL: %s (%s:%d)\n",                 \
                    (msg), __FILE__, __LINE__);                            \
            g_failed_assertions += 1;                                      \
        }                                                                  \
    } while (0)

/* Drains a stream to its natural end, returning the total row count.
 * Asserts that the terminating fetch is empty AND error-free. */
static uint64_t drain_stream(chdb_connection conn, chdb_result * stream)
{
    uint64_t rows = 0;
    for (;;) {
        chdb_result * chunk = chdb_stream_fetch_result(conn, stream);
        CHECK(chunk != NULL, "fetch never returns NULL");
        if (!chunk)
            return rows;
        const char * err = chdb_result_error(chunk);
        if (err) {
            fprintf(stderr, "  unexpected fetch error: %s\n", err);
            g_failed_assertions += 1;
            chdb_destroy_query_result(chunk);
            return rows;
        }
        uint64_t got = chdb_result_rows_read(chunk);
        if (got == 0) {
            CHECK(chdb_result_length(chunk) == 0, "terminating chunk carries no data");
            chdb_destroy_query_result(chunk);
            return rows;
        }
        rows += got;
        chdb_destroy_query_result(chunk);
    }
}

static void test_fetch_after_eof_is_idempotent_empty(chdb_connection conn)
{
    printf("== test_fetch_after_eof_is_idempotent_empty ==\n");
    chdb_result * stream = chdb_stream_query(conn, "SELECT number FROM numbers(200000)", "CSV");
    CHECK(stream != NULL && chdb_result_error(stream) == NULL, "stream init ok");

    CHECK(drain_stream(conn, stream) == 200000, "exact row count");

    /* Over-fetch three times: each call must return a fresh empty result
     * with NO error. */
    for (int i = 0; i < 3; i++) {
        chdb_result * extra = chdb_stream_fetch_result(conn, stream);
        CHECK(extra != NULL, "post-EOF fetch returns a result");
        if (!extra)
            continue;
        const char * err = chdb_result_error(extra);
        if (err) {
            fprintf(stderr, "  post-EOF fetch #%d error: %s\n", i + 1, err);
            g_failed_assertions += 1;
        }
        CHECK(chdb_result_rows_read(extra) == 0, "post-EOF fetch is empty (rows)");
        CHECK(chdb_result_length(extra) == 0, "post-EOF fetch is empty (bytes)");
        chdb_destroy_query_result(extra);
    }
    chdb_destroy_query_result(stream);
}

static void test_exhausted_handle_inert_while_new_stream_active(chdb_connection conn)
{
    printf("== test_exhausted_handle_inert_while_new_stream_active ==\n");
    chdb_result * old_stream = chdb_stream_query(conn, "SELECT number FROM numbers(1000)", "CSV");
    CHECK(old_stream != NULL && chdb_result_error(old_stream) == NULL, "old stream init ok");
    CHECK(drain_stream(conn, old_stream) == 1000, "old stream row count");

    chdb_result * new_stream = chdb_stream_query(conn, "SELECT number FROM numbers(3000)", "CSV");
    CHECK(new_stream != NULL && chdb_result_error(new_stream) == NULL, "new stream init ok");

    /* The exhausted old handle answers empty and must not disturb the new
     * stream's state. */
    chdb_result * stale = chdb_stream_fetch_result(conn, old_stream);
    CHECK(stale != NULL && chdb_result_error(stale) == NULL,
          "exhausted handle keeps returning non-error empty");
    CHECK(stale == NULL || chdb_result_rows_read(stale) == 0, "exhausted handle returns no rows");
    chdb_destroy_query_result(stale);

    CHECK(drain_stream(conn, new_stream) == 3000, "new stream unaffected, exact rows");
    chdb_destroy_query_result(new_stream);
    chdb_destroy_query_result(old_stream);
}

static void test_fetch_after_cancel_still_errors(chdb_connection conn)
{
    printf("== test_fetch_after_cancel_still_errors ==\n");
    chdb_result * stream = chdb_stream_query(conn, "SELECT number FROM numbers(1000000)", "CSV");
    CHECK(stream != NULL && chdb_result_error(stream) == NULL, "stream init ok");

    chdb_result * first = chdb_stream_fetch_result(conn, stream);
    CHECK(first != NULL && chdb_result_error(first) == NULL, "first fetch ok");
    CHECK(first == NULL || chdb_result_rows_read(first) > 0, "first fetch has data");
    chdb_destroy_query_result(first);

    chdb_stream_cancel_query(conn, stream);

    chdb_result * after = chdb_stream_fetch_result(conn, stream);
    CHECK(after != NULL && chdb_result_error(after) != NULL,
          "fetch after cancel reports an error (not silent EOF)");
    chdb_destroy_query_result(after);
    chdb_destroy_query_result(stream);
}

static void test_mid_stream_error_not_idempotent(chdb_connection conn)
{
    printf("== test_mid_stream_error_not_idempotent ==\n");
    /* The error fires past the first block, so at least one fetch succeeds
     * before a fetch surfaces the failure. */
    chdb_result * stream = chdb_stream_query(
        conn,
        "SELECT throwIf(number = 200000, 'mid-stream boom') FROM numbers(1000000)",
        "CSV");
    CHECK(stream != NULL && chdb_result_error(stream) == NULL, "stream init ok");

    int saw_data = 0;
    int saw_error = 0;
    /* The error fires at row 200000; with the default max_block_size (~65k
     * rows/fetch) it surfaces within ~4 fetches, so 64 is ample headroom.
     * The cap is only a safety net — if a smaller block size ever made the
     * loop exit without the error, saw_error stays 0 and the CHECK below
     * flags it (and we cancel the still-active stream so none is left behind). */
    for (int i = 0; i < 64 && !saw_error; i++) {
        chdb_result * chunk = chdb_stream_fetch_result(conn, stream);
        CHECK(chunk != NULL, "fetch never returns NULL");
        if (!chunk)
            break;
        const char * err = chdb_result_error(chunk);
        if (err) {
            saw_error = 1;
            CHECK(strstr(err, "mid-stream boom") != NULL, "error carries the real message");
        } else if (chdb_result_rows_read(chunk) > 0) {
            saw_data = 1;
        } else {
            /* Empty non-error before any error would be a wrong clean EOF. */
            fprintf(stderr, "  stream ended cleanly before the expected error\n");
            g_failed_assertions += 1;
            chdb_destroy_query_result(chunk);
            break;
        }
        chdb_destroy_query_result(chunk);
    }
    CHECK(saw_data, "data flowed before the error");
    CHECK(saw_error, "mid-stream error surfaced on a fetch");

    if (!saw_error) {
        /* Loop escaped without the expected error: cancel so we don't leave an
         * active streaming query behind on the connection. */
        chdb_stream_cancel_query(conn, stream);
        chdb_destroy_query_result(stream);
        return;
    }

    /* Only NATURAL end-of-stream is idempotent: after an error the stream is
     * gone and further fetches must keep reporting an error. */
    chdb_result * after = chdb_stream_fetch_result(conn, stream);
    CHECK(after != NULL && chdb_result_error(after) != NULL,
          "fetch after a mid-stream error reports an error");
    chdb_destroy_query_result(after);
    chdb_destroy_query_result(stream);
}

/* Fetches one chunk and checks its rows and bytes. */
static void check_chunk(chdb_connection conn, chdb_result * stream, uint64_t rows,
                        const char * expected, size_t expected_len, const char * what)
{
    chdb_result * chunk = chdb_stream_fetch_result(conn, stream);
    const char * err = chdb_result_error(chunk);
    size_t len = chdb_result_length(chunk);
    if (err || chdb_result_rows_read(chunk) != rows || len != expected_len
        || (len && memcmp(chdb_result_buffer(chunk), expected, len) != 0)) {
        fprintf(stderr, "  %s: error %s, %" PRIu64 " rows, %zu bytes: %.*s\n", what, err ? err : "none",
                chdb_result_rows_read(chunk), len, (int)len, len ? chdb_result_buffer(chunk) : "");
        g_failed_assertions += 1;
    }
    chdb_destroy_query_result(chunk);
}

static void test_stream_without_rows_has_the_header(chdb_connection conn)
{
    printf("== test_stream_without_rows_has_the_header ==\n");
    static const char row_binary[] = "\x01\x01n\x05UInt8";
    const struct { const char * format; const char * expected; size_t len; } cases[] = {
        {"CSVWithNames", "\"n\"\n", 4},
        {"RowBinaryWithNamesAndTypes", row_binary, sizeof(row_binary) - 1},
        {"CSV", "", 0},
        {"Null", "", 0},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        chdb_result * stream = chdb_stream_query(conn, "SELECT 1 AS n WHERE 0", cases[i].format);
        CHECK(stream != NULL && chdb_result_error(stream) == NULL, "stream init ok");
        check_chunk(conn, stream, 0, cases[i].expected, cases[i].len, cases[i].format);
        check_chunk(conn, stream, 0, "", 0, "after the header");
        chdb_destroy_query_result(stream);
    }

    /* With rows, the header is in their chunk and not repeated after them. */
    chdb_result * stream = chdb_stream_query(conn, "SELECT number AS n FROM numbers(2)", "CSVWithNames");
    check_chunk(conn, stream, 2, "\"n\"\n0\n1\n", 8, "rows with their header");
    check_chunk(conn, stream, 0, "", 0, "after the rows");
    chdb_destroy_query_result(stream);
}

static void test_totals_follow_the_rows(chdb_connection conn)
{
    printf("== test_totals_follow_the_rows ==\n");
    chdb_result * stream = chdb_stream_query(
        conn, "SELECT number AS n, count() AS c FROM numbers(2) GROUP BY n WITH TOTALS ORDER BY n", "CSV");
    check_chunk(conn, stream, 2, "0,1\n1,1\n", 8, "rows");
    check_chunk(conn, stream, 0, "\n0,2\n", 5, "totals");
    check_chunk(conn, stream, 0, "", 0, "after the totals");
    chdb_destroy_query_result(stream);
}

/* The legacy local_result_v2 streaming API (query_conn_streaming /
 * chdb_streaming_fetch_result) gets the same idempotent-EOF treatment, so
 * cover it too — it uses a separate connection type (chdb_conn), so this test
 * opens its own connection. */
static void test_legacy_fetch_after_eof_is_idempotent_empty(void)
{
    printf("== test_legacy_fetch_after_eof_is_idempotent_empty ==\n");
    char arg0[] = "clickhouse";
    char arg1[] = "--multiquery";
    char * args[] = {arg0, arg1};
    struct chdb_conn ** conn = connect_chdb(2, args);
    if (!conn) {
        fprintf(stderr, "  connect_chdb failed\n");
        g_failed_assertions += 1;
        return;
    }

    chdb_streaming_result * stream =
        query_conn_streaming(*conn, "SELECT number FROM numbers(100000)", "CSV");
    CHECK(stream != NULL, "legacy stream init returns a handle");
    CHECK(stream == NULL || chdb_streaming_result_error(stream) == NULL, "no init error");

    uint64_t rows = 0;
    for (;;) {
        struct local_result_v2 * chunk = chdb_streaming_fetch_result(*conn, stream);
        CHECK(chunk != NULL, "legacy fetch never returns NULL");
        if (!chunk)
            break;
        if (chunk->error_message) {
            fprintf(stderr, "  unexpected legacy fetch error: %s\n", chunk->error_message);
            g_failed_assertions += 1;
            free_result_v2(chunk);
            break;
        }
        uint64_t got = chunk->rows_read;
        int done = (got == 0);
        if (done)
            CHECK(chunk->len == 0, "legacy terminating chunk carries no data");
        rows += got;
        free_result_v2(chunk);
        if (done)
            break;
    }
    CHECK(rows == 100000, "legacy exact row count");

    /* Over-fetch three times past EOF: each must be empty and error-free. */
    for (int i = 0; i < 3; i++) {
        struct local_result_v2 * extra = chdb_streaming_fetch_result(*conn, stream);
        CHECK(extra != NULL, "legacy post-EOF fetch returns a result");
        if (!extra)
            continue;
        if (extra->error_message) {
            fprintf(stderr, "  legacy post-EOF fetch #%d error: %s\n", i + 1, extra->error_message);
            g_failed_assertions += 1;
        }
        CHECK(extra->rows_read == 0, "legacy post-EOF fetch is empty (rows)");
        CHECK(extra->len == 0, "legacy post-EOF fetch is empty (bytes)");
        free_result_v2(extra);
    }

    chdb_streaming_cancel_query(*conn, stream);
    close_conn(conn);
}

int main(void)
{
    char arg0[] = "clickhouse";
    char arg1[] = "--multiquery";
    char * args[] = {arg0, arg1};
    chdb_connection * conn = chdb_connect(2, args);
    if (!conn) {
        fprintf(stderr, "chdb_connect failed\n");
        return 1;
    }

    test_fetch_after_eof_is_idempotent_empty(*conn);
    test_exhausted_handle_inert_while_new_stream_active(*conn);
    test_fetch_after_cancel_still_errors(*conn);
    test_mid_stream_error_not_idempotent(*conn);
    test_stream_without_rows_has_the_header(*conn);
    test_totals_follow_the_rows(*conn);

    chdb_close_conn(conn);

    /* Legacy local_result_v2 streaming API — its own chdb_conn connection,
     * run after the new-API connection is closed (one embedded server). */
    test_legacy_fetch_after_eof_is_idempotent_empty();

    printf("\n== summary: %d failed assertions ==\n", g_failed_assertions);
    return g_failed_assertions == 0 ? 0 : 1;
}
