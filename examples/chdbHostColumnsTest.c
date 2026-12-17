/**
 * chdbHostColumnsTest.c
 *
 * The Host Columns section of chdb.h:
 *   - chdb_register_table(): every layout and null encoding as R and Julia hand
 *     their memory over, time units with epoch offsets, dictionaries, garbage
 *     under NULLs, repeated scans and a self-join, a large table read in parallel
 *     ranges, an empty table, the checks at registration and at query time, the
 *     moment destroy runs, and the connection scope.
 *   - chdb_query_columns_n(): the layout of every ClickHouse type, chunks, empty
 *     and DDL results, NULL handles, and views read from several threads.
 *
 * Build (against an already-built libchdb.so):
 *   clang examples/chdbHostColumnsTest.c -I./programs/local -L. -lchdb -lpthread -o examples/chdbHostColumnsTest
 *   LD_LIBRARY_PATH=. ./examples/chdbHostColumnsTest
 */

#include <math.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "chdb.h"

static int g_failed = 0;

#define CHECK(cond, msg)                                                   \
    do {                                                                   \
        if (!(cond)) {                                                     \
            fprintf(stderr, "  ASSERT FAIL: %s (%s:%d)\n",                 \
                    (msg), __FILE__, __LINE__);                            \
            g_failed = 1;                                                  \
        }                                                                  \
    } while (0)

static chdb_connection g_conn;

/* ---- helpers ---------------------------------------------------------- */

/// Runs sql as CSV and checks the output.
static void expect_csv(const char * sql, const char * expected)
{
    chdb_result * r = chdb_query(g_conn, sql, "CSV");
    const char * error = chdb_result_error(r);
    char msg[1024];
    if (error)
    {
        snprintf(msg, sizeof(msg), "%s: no error, got %s", sql, error);
        CHECK(0, msg);
    }
    else
    {
        size_t length = chdb_result_length(r);
        const char * buffer = chdb_result_buffer(r);
        snprintf(msg, sizeof(msg), "%s: expected [%s], got [%.*s]", sql, expected, (int)length, buffer ? buffer : "");
        CHECK(length == strlen(expected) && (length == 0 || memcmp(buffer, expected, length) == 0), msg);
    }
    chdb_destroy_query_result(r);
}

/// Runs sql and checks it fails with a message containing needle.
static void expect_query_error(const char * sql, const char * needle)
{
    chdb_result * r = chdb_query(g_conn, sql, "CSV");
    const char * error = chdb_result_error(r);
    char msg[1024];
    snprintf(msg, sizeof(msg), "%s: an error containing [%s], got [%s]", sql, needle, error ? error : "(none)");
    CHECK(error && strstr(error, needle), msg);
    chdb_destroy_query_result(r);
}

static chdb_column_source column(const char * name, uint32_t layout, const void * values)
{
    chdb_column_source c;
    memset(&c, 0, sizeof(c));
    c.struct_size = sizeof(c);
    c.name = name;
    c.layout = layout;
    c.values = values;
    return c;
}

static int g_destroyed = 0;
static void count_destroy(void * user_data)
{
    (void)user_data;
    g_destroyed += 1;
}

/// Registers the columns; checks the outcome. Returns 1 on success.
static int register_table(const char * name, chdb_column_source * columns, size_t n, uint64_t rows, const char * error_needle)
{
    const chdb_column_source * pointers[16];
    for (size_t i = 0; i < n; ++i)
        pointers[i] = &columns[i];
    chdb_result * r = chdb_register_table(g_conn, name, pointers, n, rows, NULL, count_destroy);
    const char * error = chdb_result_error(r);
    char msg[1024];
    if (error_needle)
    {
        snprintf(msg, sizeof(msg), "register %s: an error containing [%s], got [%s]", name, error_needle, error ? error : "(none)");
        CHECK(error && strstr(error, error_needle), msg);
    }
    else
    {
        snprintf(msg, sizeof(msg), "register %s: no error, got %s", name, error ? error : "");
        CHECK(!error, msg);
    }
    int ok = error == NULL;
    chdb_destroy_query_result(r);
    return ok;
}

static void unregister_table(const char * name)
{
    chdb_result * r = chdb_unregister_table(g_conn, name);
    char msg[256];
    snprintf(msg, sizeof(msg), "unregister %s: %s", name, chdb_result_error(r) ? chdb_result_error(r) : "ok");
    CHECK(!chdb_result_error(r), msg);
    chdb_destroy_query_result(r);
}

/* ---- input ------------------------------------------------------------ */

/// An R data.frame as R holds it: sentinels, NaN, doubles counting days and seconds, factor codes.
static void test_r_columns(void)
{
    printf("R columns\n");
    const int32_t na = INT32_MIN;
    int32_t integers[3] = {1, na, -3};
    double doubles[3] = {1.5, NAN, -0.25};
    int32_t logicals[3] = {1, 0, na};
    const char * strings[3] = {"a", NULL, "caf\xc3\xa9"};
    int64_t string_lengths[3] = {1, 99, 5};
    int32_t factor_codes[3] = {2, na, 1};
    const char * levels[2] = {"low", "high"};
    int64_t level_lengths[2] = {3, 4};
    double dates[3] = {19723.0, NAN, -25567.0}; /* 2024-01-01, NA, 1900-01-01 */
    double times[3] = {1704067200.1234567, NAN, 0.0};
    int64_t integer64[3] = {INT64_MAX, INT64_MIN, -1};

    chdb_column_source c[8];
    c[0] = column("i", CHDB_LAYOUT_INT32, integers);
    c[0].null_encoding = CHDB_NULLS_SENTINEL;
    c[0].null_sentinel = na;
    c[1] = column("d", CHDB_LAYOUT_FLOAT64, doubles);
    c[1].null_encoding = CHDB_NULLS_NAN;
    c[2] = column("l", CHDB_LAYOUT_INT32, logicals);
    c[2].type = "Nullable(Bool)";
    c[2].null_encoding = CHDB_NULLS_SENTINEL;
    c[2].null_sentinel = na;
    c[3] = column("s", CHDB_LAYOUT_STRING_VIEWS, strings);
    c[3].lengths = string_lengths;
    c[3].null_encoding = CHDB_NULLS_NULL_POINTER;
    chdb_column_source level_column = column(NULL, CHDB_LAYOUT_STRING_VIEWS, levels);
    level_column.lengths = level_lengths;
    c[4] = column("f", CHDB_LAYOUT_DICTIONARY, factor_codes);
    c[4].code_layout = CHDB_LAYOUT_INT32;
    c[4].code_base = 1;
    c[4].dictionary = &level_column;
    c[4].dictionary_size = 2;
    c[4].null_encoding = CHDB_NULLS_SENTINEL;
    c[4].null_sentinel = na;
    c[5] = column("date", CHDB_LAYOUT_FLOAT64, dates);
    c[5].type = "Nullable(Date32)";
    c[5].time_unit = CHDB_TIME_DAYS;
    c[5].null_encoding = CHDB_NULLS_NAN;
    c[6] = column("t", CHDB_LAYOUT_FLOAT64, times);
    c[6].type = "Nullable(DateTime64(6, 'Asia/Shanghai'))";
    c[6].time_unit = CHDB_TIME_SECONDS;
    c[6].null_encoding = CHDB_NULLS_NAN;
    c[7] = column("i64", CHDB_LAYOUT_INT64, integer64);
    c[7].null_encoding = CHDB_NULLS_SENTINEL;
    c[7].null_sentinel = INT64_MIN;
    if (!register_table("r_df", c, 8, 3, NULL))
        return;

    expect_csv("SELECT toTypeName(i), toTypeName(d), toTypeName(l), toTypeName(s), toTypeName(f), toTypeName(date), toTypeName(t), "
               "toTypeName(i64) FROM r_df LIMIT 1",
        "\"Nullable(Int32)\",\"Nullable(Float64)\",\"Nullable(Bool)\",\"Nullable(String)\",\"LowCardinality(Nullable(String))\","
        "\"Nullable(Date32)\",\"Nullable(DateTime64(6, 'Asia/Shanghai'))\",\"Nullable(Int64)\"\n");
    expect_csv("SELECT i, d, l, s, f, date, toString(t, 'UTC'), i64 FROM r_df ORDER BY i NULLS LAST",
        "-3,-0.25,\\N,\"café\",\"low\",\"1900-01-01\",\"1970-01-01 00:00:00.000000\",-1\n"
        "1,1.5,true,\"a\",\"high\",\"2024-01-01\",\"2024-01-01 00:00:00.123457\",9223372036854775807\n"
        "\\N,\\N,false,\\N,\\N,\\N,\\N,\\N\n");
    /* Read again, twice in one query, and one column only. */
    expect_csv("SELECT count() FROM r_df AS a JOIN r_df AS b ON a.i = b.i", "2\n");
    expect_csv("SELECT sum(i) FROM r_df", "-2\n");
    expect_csv("SELECT count() FROM r_df", "3\n");
    unregister_table("r_df");
}

/// Julia's columns: plain vectors, Bool bytes and bits, Rata Die epochs, contiguous strings,
/// null byte maps, validity bits from an offset, 0-based UInt32 codes.
static void test_julia_columns(void)
{
    printf("Julia columns\n");
    int64_t ints[4] = {10, 20, 30, 40};
    uint8_t bools[4] = {1, 0, 7, 0};
    uint8_t bits[1] = {0x05}; /* 1, 0, 1, 0 */
    int64_t days[4] = {719163, 738886, 0, 693596}; /* Dates.value: 1970-01-01, 2024-01-01, garbage under NULL, 1900-01-01 */
    int64_t millis[4] = {62135683200000LL, 62135683200001LL, 62135683200000LL + 3600000LL, 62135683200000LL + 86400000LL};
    uint8_t null_bytes[4] = {0, 0, 1, 0};
    const char text[] = "xyhello";
    int64_t offsets[5] = {0, 1, 2, 2, 7};
    uint8_t validity[1] = {0x1A}; /* from bit 1: rows 1,0,1,1 -> NULL at row 1 */
    uint32_t codes[4] = {1, 0, 1, 1};
    const char pool[] = "noyes";
    int64_t pool_offsets[3] = {0, 2, 5};

    chdb_column_source c[7];
    c[0] = column("n", CHDB_LAYOUT_INT64, ints);
    c[1] = column("b", CHDB_LAYOUT_BOOL8, bools);
    c[2] = column("bits", CHDB_LAYOUT_BITS, bits);
    c[3] = column("day", CHDB_LAYOUT_INT64, days);
    c[3].type = "Nullable(Date32)";
    c[3].time_unit = CHDB_TIME_DAYS;
    c[3].epoch_offset = 719163;
    c[3].null_encoding = CHDB_NULLS_NULL_BYTES;
    c[3].nulls = null_bytes;
    c[4] = column("ms", CHDB_LAYOUT_INT64, millis);
    c[4].type = "DateTime64(3, 'UTC')";
    c[4].time_unit = CHDB_TIME_MILLISECONDS;
    c[4].epoch_offset = 62135683200000LL;
    c[5] = column("s", CHDB_LAYOUT_STRING_OFFSETS, text);
    c[5].offsets = offsets;
    c[5].null_encoding = CHDB_NULLS_VALIDITY_BITS;
    c[5].nulls = validity;
    c[5].null_bit_offset = 1;
    chdb_column_source pool_column = column(NULL, CHDB_LAYOUT_STRING_OFFSETS, pool);
    pool_column.offsets = pool_offsets;
    c[6] = column("p", CHDB_LAYOUT_DICTIONARY, codes);
    c[6].code_layout = CHDB_LAYOUT_UINT32;
    c[6].dictionary = &pool_column;
    c[6].dictionary_size = 2;
    if (!register_table("jl_df", c, 7, 4, NULL))
        return;

    expect_csv("SELECT toTypeName(n), toTypeName(b), toTypeName(bits), toTypeName(day), toTypeName(ms), toTypeName(s), toTypeName(p) "
               "FROM jl_df LIMIT 1",
        "\"Int64\",\"Bool\",\"Bool\",\"Nullable(Date32)\",\"DateTime64(3, 'UTC')\",\"Nullable(String)\",\"LowCardinality(String)\"\n");
    expect_csv("SELECT n, b, bits, day, ms, s, p FROM jl_df ORDER BY n",
        "10,true,true,\"1970-01-01\",\"1970-01-01 00:00:00.000\",\"x\",\"yes\"\n"
        "20,false,false,\"2024-01-01\",\"1970-01-01 00:00:00.001\",\\N,\"no\"\n"
        "30,true,true,\\N,\"1970-01-01 01:00:00.000\",\"\",\"yes\"\n"
        "40,false,false,\"1900-01-01\",\"1970-01-02 00:00:00.000\",\"hello\",\"yes\"\n");
    unregister_table("jl_df");
}

/// Conversions to explicit types, and what fails when a query reads the rows.
static void test_conversions(void)
{
    printf("conversions\n");
    int32_t small[3] = {1, -2, 300};
    double flags[3] = {0.0, 2.5, -1.0};
    const char * uuids[1] = {"6d38d288-5b13-4714-b6e4-faa59ffd49d8"};
    int64_t uuid_lengths[1] = {36};
    const char fixed[] = "abcdef";

    chdb_column_source c[5];
    c[0] = column("i16", CHDB_LAYOUT_INT32, small);
    c[0].type = "Int16";
    c[1] = column("text", CHDB_LAYOUT_INT32, small);
    c[1].type = "String";
    c[2] = column("flag", CHDB_LAYOUT_FLOAT64, flags);
    c[2].type = "Bool";
    c[3] = column("i8", CHDB_LAYOUT_INT32, small);
    c[3].type = "Int8";
    c[4] = column("fs", CHDB_LAYOUT_FIXED_BYTES, fixed);
    c[4].value_width = 2;
    if (register_table("conv", c, 5, 3, NULL))
    {
        expect_csv("SELECT i16, text, flag, fs FROM conv ORDER BY i16", "-2,\"-2\",true,\"cd\"\n1,\"1\",false,\"ab\"\n300,\"300\",true,\"ef\"\n");
        /* 300 does not fit Int8: an error when read, not a wrapped value. */
        expect_query_error("SELECT sum(i8) FROM conv", "i8");
        unregister_table("conv");
    }

    chdb_column_source u = column("u", CHDB_LAYOUT_STRING_VIEWS, uuids);
    u.lengths = uuid_lengths;
    u.type = "UUID";
    if (register_table("uuids", &u, 1, 1, NULL))
    {
        expect_csv("SELECT u, toTypeName(u) FROM uuids", "\"6d38d288-5b13-4714-b6e4-faa59ffd49d8\",\"UUID\"\n");
        unregister_table("uuids");
    }

    /* Errors found only by reading: decreasing offsets, a code outside the dictionary, a date out of range. */
    int64_t bad_offsets[3] = {0, 3, 1};
    chdb_column_source o = column("s", CHDB_LAYOUT_STRING_OFFSETS, "abc");
    o.offsets = bad_offsets;
    if (register_table("bad_offsets", &o, 1, 2, NULL))
    {
        expect_query_error("SELECT * FROM bad_offsets", "offsets decrease");
        unregister_table("bad_offsets");
    }
    int32_t bad_codes[2] = {0, 5};
    const char * entries[1] = {"only"};
    int64_t entry_lengths[1] = {4};
    chdb_column_source entry_column = column(NULL, CHDB_LAYOUT_STRING_VIEWS, entries);
    entry_column.lengths = entry_lengths;
    chdb_column_source d = column("d", CHDB_LAYOUT_DICTIONARY, bad_codes);
    d.code_layout = CHDB_LAYOUT_INT32;
    d.dictionary = &entry_column;
    d.dictionary_size = 1;
    if (register_table("bad_codes", &d, 1, 2, NULL))
    {
        expect_query_error("SELECT * FROM bad_codes", "outside the dictionary");
        unregister_table("bad_codes");
    }
    int32_t far[1] = {INT32_MAX};
    chdb_column_source t = column("t", CHDB_LAYOUT_INT32, far);
    t.type = "Date";
    t.time_unit = CHDB_TIME_DAYS;
    if (register_table("far", &t, 1, 1, NULL))
    {
        expect_query_error("SELECT * FROM far", "outside the range of Date");
        unregister_table("far");
    }
}

/// A table of 3 million rows, read in ranges by several threads, and an empty one.
static void test_sizes(void)
{
    printf("sizes\n");
    const size_t rows = 3000000;
    int64_t * values = malloc(rows * sizeof(int64_t));
    for (size_t i = 0; i < rows; ++i)
        values[i] = (int64_t)i + 1;
    chdb_column_source c = column("x", CHDB_LAYOUT_INT64, values);
    if (register_table("big", &c, 1, rows, NULL))
    {
        expect_csv("SELECT count(), sum(x), min(x), max(x) FROM big SETTINGS max_threads = 8", "3000000,4500001500000,1,3000000\n");
        expect_csv("SELECT count() FROM (SELECT DISTINCT x FROM big)", "3000000\n");
        unregister_table("big");
    }
    free(values);

    /* A column of NULLs only. */
    uint8_t zeros[2] = {0, 0}, all_null[2] = {1, 1}, one_value[2] = {1, 0};
    chdb_column_source n = column("n", CHDB_LAYOUT_UINT8, zeros);
    n.type = "Nullable(Nothing)";
    n.null_encoding = CHDB_NULLS_NULL_BYTES;
    n.nulls = all_null;
    if (register_table("nothing", &n, 1, 2, NULL))
    {
        expect_csv("SELECT toTypeName(n), count(), countIf(n IS NULL) FROM nothing GROUP BY 1", "\"Nullable(Nothing)\",2,2\n");
        unregister_table("nothing");
    }
    n.nulls = one_value;
    if (register_table("something", &n, 1, 2, NULL))
    {
        expect_query_error("SELECT * FROM something", "holds only NULLs");
        unregister_table("something");
    }

    chdb_column_source e[2];
    e[0] = column("a", CHDB_LAYOUT_INT32, NULL);
    e[1] = column("s", CHDB_LAYOUT_STRING_VIEWS, NULL);
    if (register_table("empty", e, 2, 0, NULL))
    {
        expect_csv("SELECT count(), max(a) FROM empty", "0,0\n");
        unregister_table("empty");
    }
}

/// What registration refuses, with its message.
static void test_checks(void)
{
    printf("checks\n");
    int32_t ints[2] = {1, 2};
    double doubles[2] = {1, 2};
    const char * strings[2] = {"a", "b"};
    int64_t lengths[2] = {1, 1};
    const int destroyed_before = g_destroyed;

    chdb_column_source c = column("a", CHDB_LAYOUT_INT32, ints);
    chdb_column_source two[2] = {column("a", CHDB_LAYOUT_INT32, ints), column("a", CHDB_LAYOUT_INT32, ints)};
    register_table("dup", two, 2, 2, "appears twice");

    c.struct_size = 16;
    register_table("small", &c, 1, 2, "struct_size");
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.reserved = 1;
    register_table("reserved", &c, 1, 2, "reserved");
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.null_encoding = CHDB_NULLS_NAN;
    register_table("nan_int", &c, 1, 2, "NaN as NULL");
    c = column("a", CHDB_LAYOUT_FLOAT64, doubles);
    c.null_encoding = CHDB_NULLS_SENTINEL;
    register_table("sentinel_float", &c, 1, 2, "null sentinel");
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.type = "Int32";
    c.null_encoding = CHDB_NULLS_SENTINEL;
    register_table("not_nullable", &c, 1, 2, "make it Nullable");
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.type = "Date32";
    register_table("no_unit", &c, 1, 2, "needs a time unit");
    c = column("a", CHDB_LAYOUT_STRING_VIEWS, strings);
    c.lengths = lengths;
    c.time_unit = CHDB_TIME_DAYS;
    register_table("unit_string", &c, 1, 2, "time unit needs a date or time type");
    c = column("a", CHDB_LAYOUT_DICTIONARY, ints);
    c.code_layout = CHDB_LAYOUT_INT32;
    register_table("no_dictionary", &c, 1, 2, "needs a dictionary");
    chdb_column_source old_dictionary = column(NULL, CHDB_LAYOUT_STRING_VIEWS, strings);
    old_dictionary.lengths = lengths;
    old_dictionary.struct_size = 16;
    c.dictionary = &old_dictionary;
    c.dictionary_size = 2;
    register_table("small_dictionary", &c, 1, 2, "the dictionary's struct_size");
    c = column("a", CHDB_LAYOUT_INT32, (const char *)ints + 1);
    register_table("misaligned", &c, 1, 1, "not aligned");
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.type = "NoSuchType";
    register_table("bad_type", &c, 1, 2, "NoSuchType");
    c = column("a", CHDB_LAYOUT_STRING_VIEWS, strings);
    register_table("no_lengths", &c, 1, 2, "needs lengths");
    c = column("a", CHDB_LAYOUT_INT32, NULL);
    register_table("no_values", &c, 1, 2, "values is NULL");
    c = column("a", CHDB_LAYOUT_STRING_VIEWS, strings);
    c.type = "Array(Int32)";
    c.lengths = lengths;
    register_table("no_cast", &c, 1, 2, NULL) && (unregister_table("no_cast"), 1);
    c = column("a", CHDB_LAYOUT_INT32, ints);
    c.type = "Map(String, UInt8)";
    register_table("map_from_int", &c, 1, 2, "does not convert");

    /* A name the connection already has. */
    c = column("a", CHDB_LAYOUT_INT32, ints);
    if (register_table("taken", &c, 1, 2, NULL))
    {
        register_table("taken", &c, 1, 2, "already exists");
        unregister_table("taken");
    }
    expect_csv("CREATE TEMPORARY TABLE sql_temp (x Int32)", "");
    register_table("sql_temp", &c, 1, 2, "already exists");
    chdb_result * r = chdb_unregister_table(g_conn, "sql_temp");
    CHECK(chdb_result_error(r) && strstr(chdb_result_error(r), "No table"), "unregistering a SQL temporary table fails");
    chdb_destroy_query_result(r);
    expect_csv("DROP TABLE sql_temp", "");
    r = chdb_unregister_table(g_conn, "never_registered");
    CHECK(chdb_result_error(r) != NULL, "unregistering an unknown name fails");
    chdb_destroy_query_result(r);
    /* Only the two registrations that succeeded, taken and no_cast, were destroyed. */
    CHECK(g_destroyed == destroyed_before + 2, "failed registrations do not call destroy");
}

/// destroy runs once the table is gone: unregistered, dropped, or with its connection.
static void test_lifetime(void)
{
    printf("lifetime\n");
    int32_t ints[2] = {1, 2};
    chdb_column_source c = column("a", CHDB_LAYOUT_INT32, ints);

    g_destroyed = 0;
    register_table("life", &c, 1, 2, NULL);
    expect_csv("SELECT sum(a) FROM life", "3\n");
    CHECK(g_destroyed == 0, "destroy waits while the table is registered");
    unregister_table("life");
    CHECK(g_destroyed == 1, "unregistering calls destroy");
    expect_query_error("SELECT * FROM life", "life");

    register_table("dropped", &c, 1, 2, NULL);
    expect_csv("DROP TABLE dropped", "");
    CHECK(g_destroyed == 2, "DROP TABLE calls destroy");

    /* Another connection to the same engine neither sees the table nor keeps it. */
    char * argv[] = {"clickhouse"};
    chdb_connection * other = chdb_connect(1, argv);
    CHECK(other != NULL, "second connection");
    if (!other)
        return;
    chdb_connection mine = g_conn;
    g_conn = *other;
    register_table("scoped", &c, 1, 2, NULL);
    expect_csv("SELECT sum(a) FROM scoped", "3\n");
    g_conn = mine;
    expect_query_error("SELECT * FROM scoped", "scoped");
    chdb_close_conn(other);
    CHECK(g_destroyed == 3, "closing the connection calls destroy");
}

/* ---- output ----------------------------------------------------------- */

static chdb_result * query_columns(const char * sql)
{
    chdb_result * r = chdb_query_columns_n(g_conn, sql, strlen(sql));
    char msg[1024];
    snprintf(msg, sizeof(msg), "%s: %s", sql, chdb_result_error(r) ? chdb_result_error(r) : "ok");
    CHECK(r && !chdb_result_error(r), msg);
    return r;
}

static void check_column(chdb_column c, const char * what, uint32_t layout, const char * type, uint32_t width)
{
    char msg[512];
    snprintf(msg, sizeof(msg), "%s: layout %u (want %u), type %s (want %s), width %u (want %u)", what,
        chdb_column_layout(c), layout, chdb_column_type(c) ? chdb_column_type(c) : "NULL", type, chdb_column_value_width(c), width);
    CHECK(c && chdb_column_layout(c) == layout && chdb_column_type(c) && strcmp(chdb_column_type(c), type) == 0
        && chdb_column_value_width(c) == width, msg);
}

static void test_output_types(void)
{
    printf("output types\n");
    chdb_result * r = query_columns(
        "SELECT toInt8(-1) AS i8, toUInt64(18446744073709551615) AS u64, 2.5 AS f64, true AS b, toDecimal32(1.25, 2) AS d32, "
        "toDecimal128(-1.5, 3) AS d128, toDate('2024-01-02') AS d, toDate32('1900-01-01') AS d32x, "
        "toDateTime('2024-01-01 08:00:00', 'Asia/Shanghai') AS dt, toDateTime64('2024-01-01 00:00:00.123', 3, 'UTC') AS dt64, "
        "CAST('b' AS Enum8('a' = 1, 'b' = -2)) AS e, toUUID('6d38d288-5b13-4714-b6e4-faa59ffd49d8') AS u, "
        "toIPv4('1.2.3.4') AS ip4, toIPv6('2001:db8::1') AS ip6, 'café' AS s, toFixedString('xy', 3) AS fs, "
        "CAST(NULL AS Nullable(Int32)) AS n, toLowCardinality('lc') AS lc, toInt128(-2) AS i128, toBFloat16(1.5) AS bf, "
        "INTERVAL 3 DAY AS iv, NULL AS nothing, uniqState(1) AS agg");
    CHECK(chdb_result_chunk_count(r) == 1 && chdb_result_row_count(r) == 1, "one chunk, one row");
    CHECK(chdb_result_buffer(r) == NULL && chdb_result_column_count(r) == 23, "no buffer, 23 columns");
    int col = 0;
    chdb_column c;

    c = chdb_result_column(r, 0, col++);
    check_column(c, "Int8", CHDB_LAYOUT_INT8, "Int8", 1);
    CHECK(*(const int8_t *)chdb_column_values(c) == -1, "Int8 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "UInt64", CHDB_LAYOUT_UINT64, "UInt64", 8);
    CHECK(*(const uint64_t *)chdb_column_values(c) == UINT64_MAX, "UInt64 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Float64", CHDB_LAYOUT_FLOAT64, "Float64", 8);
    CHECK(*(const double *)chdb_column_values(c) == 2.5, "Float64 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Bool", CHDB_LAYOUT_BOOL8, "Bool", 1);
    CHECK(*(const uint8_t *)chdb_column_values(c) == 1, "Bool value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Decimal32", CHDB_LAYOUT_INT32, "Decimal(9, 2)", 4);
    CHECK(*(const int32_t *)chdb_column_values(c) == 125, "Decimal32 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Decimal128", CHDB_LAYOUT_FIXED_BYTES, "Decimal(38, 3)", 16);
    CHECK(*(const int64_t *)chdb_column_values(c) == -1500 && ((const int64_t *)chdb_column_values(c))[1] == -1, "Decimal128 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Date", CHDB_LAYOUT_UINT16, "Date", 2);
    CHECK(*(const uint16_t *)chdb_column_values(c) == 19724, "Date value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Date32", CHDB_LAYOUT_INT32, "Date32", 4);
    CHECK(*(const int32_t *)chdb_column_values(c) == -25567, "Date32 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "DateTime", CHDB_LAYOUT_UINT32, "DateTime('Asia/Shanghai')", 4);
    CHECK(*(const uint32_t *)chdb_column_values(c) == 1704067200u, "DateTime value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "DateTime64", CHDB_LAYOUT_INT64, "DateTime64(3, 'UTC')", 8);
    CHECK(*(const int64_t *)chdb_column_values(c) == 1704067200123LL, "DateTime64 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Enum8", CHDB_LAYOUT_INT8, "Enum8('b' = -2, 'a' = 1)", 1);
    CHECK(*(const int8_t *)chdb_column_values(c) == -2, "Enum8 code");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "UUID", CHDB_LAYOUT_FIXED_BYTES, "UUID", 16);
    const uint8_t uuid[16] = {0x6d, 0x38, 0xd2, 0x88, 0x5b, 0x13, 0x47, 0x14, 0xb6, 0xe4, 0xfa, 0xa5, 0x9f, 0xfd, 0x49, 0xd8};
    CHECK(memcmp(chdb_column_values(c), uuid, 16) == 0, "UUID bytes in text order");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "IPv4", CHDB_LAYOUT_UINT32, "IPv4", 4);
    CHECK(*(const uint32_t *)chdb_column_values(c) == 0x01020304u, "IPv4 value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "IPv6", CHDB_LAYOUT_FIXED_BYTES, "IPv6", 16);
    const uint8_t ip6[16] = {0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
    CHECK(memcmp(chdb_column_values(c), ip6, 16) == 0, "IPv6 bytes in network order");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "String", CHDB_LAYOUT_STRING_OFFSETS, "String", 0);
    CHECK(chdb_column_offsets(c)[0] == 0 && chdb_column_offsets(c)[1] == 5 && memcmp(chdb_column_values(c), "caf\xc3\xa9", 5) == 0, "String bytes");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "FixedString", CHDB_LAYOUT_FIXED_BYTES, "FixedString(3)", 3);
    CHECK(memcmp(chdb_column_values(c), "xy\0", 3) == 0, "FixedString bytes");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Nullable(Int32)", CHDB_LAYOUT_INT32, "Nullable(Int32)", 4);
    CHECK(chdb_column_null_map(c) && chdb_column_null_map(c)[0] == 1, "null map");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "LowCardinality", CHDB_LAYOUT_STRING_OFFSETS, "LowCardinality(String)", 0);
    CHECK(chdb_column_offsets(c)[1] == 2 && memcmp(chdb_column_values(c), "lc", 2) == 0, "LowCardinality materialized");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Int128", CHDB_LAYOUT_FIXED_BYTES, "Int128", 16);
    CHECK(((const int64_t *)chdb_column_values(c))[0] == -2 && ((const int64_t *)chdb_column_values(c))[1] == -1, "Int128 little-endian");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "BFloat16", CHDB_LAYOUT_FLOAT32, "BFloat16", 4);
    CHECK(*(const float *)chdb_column_values(c) == 1.5f, "BFloat16 widened");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Interval", CHDB_LAYOUT_INT64, "IntervalDay", 8);
    CHECK(*(const int64_t *)chdb_column_values(c) == 3, "Interval value");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "Nullable(Nothing)", CHDB_LAYOUT_UINT8, "Nullable(Nothing)", 1);
    CHECK(chdb_column_null_map(c) && chdb_column_null_map(c)[0] == 1, "NULL only");
    c = chdb_result_column(r, 0, col++);
    check_column(c, "AggregateFunction", CHDB_LAYOUT_STRING_OFFSETS, "AggregateFunction(1, uniq, UInt8)", 0);
    CHECK(chdb_column_offsets(c)[1] > 0, "AggregateFunction as text");
    CHECK(chdb_result_column(r, 0, col) == NULL && chdb_result_column(r, 1, 0) == NULL && chdb_result_column(r, 0, -1) == NULL,
        "out of range is NULL");
    chdb_destroy_query_result(r);

    /* Nested types. */
    r = query_columns(
        "SELECT [1, 2, 3] AS a, [NULL, 'x'] AS an, CAST((1, 'v'), 'Tuple(k UInt8, w String)') AS t, map('k', 7, 'l', 8) AS m, "
        "[toLowCardinality('p')] AS alc");
    c = chdb_result_column(r, 0, 0);
    check_column(c, "Array", CHDB_LAYOUT_LIST, "Array(UInt8)", 0);
    CHECK(chdb_column_offsets(c)[0] == 0 && chdb_column_offsets(c)[1] == 3 && chdb_column_child_count(c) == 1, "Array offsets");
    chdb_column child = chdb_column_child(c, 0);
    check_column(child, "Array element", CHDB_LAYOUT_UINT8, "UInt8", 1);
    CHECK(chdb_column_row_count(child) == 3 && ((const uint8_t *)chdb_column_values(child))[2] == 3, "Array elements");
    c = chdb_result_column(r, 0, 1);
    child = chdb_column_child(c, 0);
    check_column(child, "Array(Nullable) element", CHDB_LAYOUT_STRING_OFFSETS, "Nullable(String)", 0);
    CHECK(chdb_column_null_map(child) && chdb_column_null_map(child)[0] == 1 && chdb_column_null_map(child)[1] == 0, "nested null map");
    c = chdb_result_column(r, 0, 2);
    check_column(c, "Tuple", CHDB_LAYOUT_STRUCT, "Tuple(k UInt8, w String)", 0);
    CHECK(chdb_column_child_count(c) == 2 && strcmp(chdb_column_child_name(c, 0), "k") == 0
        && strcmp(chdb_column_child_name(c, 1), "w") == 0 && chdb_column_child_name(c, 2) == NULL, "Tuple names");
    c = chdb_result_column(r, 0, 3);
    check_column(c, "Map", CHDB_LAYOUT_LIST, "Map(String, UInt8)", 0);
    child = chdb_column_child(c, 0);
    CHECK(chdb_column_offsets(c)[1] == 2 && chdb_column_layout(child) == CHDB_LAYOUT_STRUCT
        && strcmp(chdb_column_child_name(child, 0), "keys") == 0 && strcmp(chdb_column_child_name(child, 1), "values") == 0, "Map entries");
    CHECK(((const uint8_t *)chdb_column_values(chdb_column_child(child, 1)))[1] == 8, "Map values");
    c = chdb_result_column(r, 0, 4);
    child = chdb_column_child(c, 0);
    check_column(child, "Array(LowCardinality) element", CHDB_LAYOUT_STRING_OFFSETS, "LowCardinality(String)", 0);
    chdb_destroy_query_result(r);
}

static void test_output_shapes(void)
{
    printf("output shapes\n");
    /* Several chunks. */
    chdb_result * r = query_columns("SELECT number FROM numbers(25000) SETTINGS max_block_size = 1000, max_threads = 1");
    uint64_t chunks = chdb_result_chunk_count(r);
    uint64_t rows = 0, sum = 0;
    for (uint64_t i = 0; i < chunks; ++i)
    {
        chdb_column c = chdb_result_column(r, i, 0);
        const uint64_t * values = chdb_column_values(c);
        for (uint64_t j = 0; j < chdb_column_row_count(c); ++j)
            sum += values[j];
        rows += chdb_column_row_count(c);
    }
    CHECK(chunks > 1 && rows == 25000 && chdb_result_row_count(r) == 25000 && sum == 312487500ull, "chunks add up");

    /* A result stays readable after later queries on the connection. */
    expect_csv("SELECT 1", "1\n");
    CHECK(((const uint64_t *)chdb_column_values(chdb_result_column(r, 0, 0)))[1] == 1, "earlier result still valid");
    chdb_destroy_query_result(r);

    /* Empty results keep their columns; DDL has none; errors are errors. */
    r = query_columns("SELECT number AS x FROM numbers(3) WHERE 0");
    CHECK(chdb_result_column_count(r) == 1 && chdb_result_chunk_count(r) == 0 && chdb_result_row_count(r) == 0, "empty result");
    chdb_destroy_query_result(r);
    r = query_columns("CREATE TABLE IF NOT EXISTS hc_ddl (x UInt8) ENGINE = Memory");
    CHECK(chdb_result_column_count(r) == 0 && chdb_result_chunk_count(r) == 0, "DDL result");
    chdb_destroy_query_result(r);
    r = chdb_query_columns_n(g_conn, "SELEC 1", 7);
    CHECK(chdb_result_error(r) != NULL && chdb_result_chunk_count(r) == 0, "a failed query");
    chdb_destroy_query_result(r);

    /* Parameters. */
    const char * names[1] = {"n"};
    const size_t name_lens[1] = {1};
    const char * values[1] = {"41"};
    const size_t value_lens[1] = {2};
    const char * sql = "SELECT {n:UInt8} + 1 AS x";
    r = chdb_query_columns_with_params_n(g_conn, sql, strlen(sql), names, name_lens, values, value_lens, 1);
    CHECK(!chdb_result_error(r) && *(const uint16_t *)chdb_column_values(chdb_result_column(r, 0, 0)) == 42, "parameters");
    chdb_destroy_query_result(r);

    /* NULL handles and other results. */
    CHECK(chdb_column_layout(NULL) == CHDB_LAYOUT_UNSUPPORTED && chdb_column_type(NULL) == NULL && chdb_column_values(NULL) == NULL
        && chdb_column_child(NULL, 0) == NULL && chdb_result_column(NULL, 0, 0) == NULL && chdb_result_row_count(NULL) == 0, "NULL handles");
    r = chdb_query(g_conn, "SELECT 1", "CSV");
    CHECK(chdb_result_chunk_count(r) == 0 && chdb_result_column(r, 0, 0) == NULL, "a formatted result has no columns");
    chdb_destroy_query_result(r);
}

/* A host table queried back as columns, the round trip a binding makes. */
static void test_round_trip(void)
{
    printf("round trip\n");
    int32_t integers[4] = {4, INT32_MIN, 6, 7};
    chdb_column_source c = column("v", CHDB_LAYOUT_INT32, integers);
    c.null_encoding = CHDB_NULLS_SENTINEL;
    c.null_sentinel = INT32_MIN;
    if (!register_table("round", &c, 1, 4, NULL))
        return;
    chdb_result * r = query_columns("SELECT v FROM round ORDER BY v NULLS FIRST");
    chdb_column column_view = chdb_result_column(r, 0, 0);
    const int32_t * values = chdb_column_values(column_view);
    const uint8_t * null_map = chdb_column_null_map(column_view);
    CHECK(chdb_column_row_count(column_view) == 4 && null_map[0] == 1 && values[1] == 4 && values[3] == 7, "round trip");
    chdb_destroy_query_result(r);
    unregister_table("round");
}

struct reader
{
    chdb_result * result;
    uint64_t sum;
};

static void * read_all(void * arg)
{
    struct reader * reader = arg;
    for (int repeat = 0; repeat < 20; ++repeat)
    {
        uint64_t sum = 0;
        for (uint64_t i = 0; i < chdb_result_chunk_count(reader->result); ++i)
        {
            chdb_column c = chdb_result_column(reader->result, i, 0);
            const uint64_t * values = chdb_column_values(c);
            for (uint64_t j = 0; j < chdb_column_row_count(c); ++j)
                sum += values[j];
        }
        reader->sum = sum;
    }
    return NULL;
}

static void test_concurrent_reads(void)
{
    printf("concurrent reads\n");
    chdb_result * r = query_columns("SELECT number FROM numbers(200000) SETTINGS max_block_size = 7000");
    pthread_t threads[4];
    struct reader readers[4];
    for (int i = 0; i < 4; ++i)
    {
        readers[i].result = r;
        readers[i].sum = 0;
        pthread_create(&threads[i], NULL, read_all, &readers[i]);
    }
    for (int i = 0; i < 4; ++i)
    {
        pthread_join(threads[i], NULL);
        CHECK(readers[i].sum == 19999900000ull, "each thread reads every row");
    }
    chdb_destroy_query_result(r);
}

int main(void)
{
    char * argv[] = {"clickhouse"};
    chdb_connection * conn = chdb_connect(1, argv);
    CHECK(conn != NULL, "connect");
    if (!conn)
        return 1;
    g_conn = *conn;

    test_r_columns();
    test_julia_columns();
    test_conversions();
    test_sizes();
    test_checks();
    test_round_trip();
    test_output_types();
    test_output_shapes();
    test_concurrent_reads();
    test_lifetime();

    chdb_close_conn(conn);

    if (g_failed)
    {
        fprintf(stderr, "FAIL\n");
        return 1;
    }
    printf("PASS\n");
    return 0;
}
