#!python3
"""
Tests for chdb_query_arrow / chdb_stream_query_arrow / chdb_stream_fetch_arrow.

These tests call the non-Python libchdb.so directly via ctypes, decode the
Arrow C Data Interface stream with pyarrow's `_import_from_c`, and value-check
the result.

Requires libchdb.so built from a NOT USE_PYTHON configuration with the new
arrow symbols. If libchdb.so is missing or built without them, the tests are
skipped.
"""

import ctypes
import json
import os
import shutil
import sys
import unittest

import pyarrow as pa


# Only this platform's library: on Windows, a Linux libchdb.so left in the tree
# by a local build is not loadable, and the Windows library is libchdb.dll.
_LIB_NAMES = ["libchdb.dll"] if sys.platform == "win32" else ["libchdb.so", "libchdb.dylib"]


def _candidate_libchdb_paths():
    if os.environ.get("CHDB_LIB_PATH"):
        yield os.environ["CHDB_LIB_PATH"]
    here = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(here)
    yield from (os.path.join(project_root, n) for n in _LIB_NAMES)
    yield from (os.path.join(project_root, "buildlib", n) for n in _LIB_NAMES)
    if sys.platform == "win32":
        # shutil.which only matches program (PATHEXT) extensions on Windows, not .dll.
        path_dirs = os.environ.get("PATH", "").split(os.pathsep)
        yield from (os.path.join(d, "libchdb.dll") for d in path_dirs if d)
    else:
        on_path = shutil.which("libchdb.so")
        if on_path:
            yield on_path


def _find_libchdb_path():
    for path in _candidate_libchdb_paths():
        if os.path.exists(path):
            return path
    return None


_LIBCHDB_PATH = _find_libchdb_path()


def _extension_name(field):
    if hasattr(field.type, "extension_name"):
        return field.type.extension_name
    value = (field.metadata or {}).get(b"ARROW:extension:name")
    return value.decode() if value else None


def _json_value(value):
    value = value.as_py() if hasattr(value, "as_py") else value
    if isinstance(value, bytes):
        value = value.decode()
    return json.loads(value) if isinstance(value, str) else value


class ArrowArrayStruct(ctypes.Structure):
    pass


# ArrowArrayStream from arrow/c/abi.h — opaque to ctypes; we only need its
# address. pyarrow will dereference it via _import_from_c.
class ArrowArrayStream(ctypes.Structure):
    _fields_ = [
        # Callbacks (pointers). Treated as opaque void*.
        ("get_schema", ctypes.c_void_p),
        ("get_next", ctypes.c_void_p),
        ("get_last_error", ctypes.c_void_p),
        ("release", ctypes.c_void_p),
        ("private_data", ctypes.c_void_p),
    ]


class ChdbArrowOptions(ctypes.Structure):
    _fields_ = [
        ("unsupported_as_binary", ctypes.c_int),
        ("low_cardinality_as_dictionary", ctypes.c_int),
        ("string_as_string", ctypes.c_int),
    ]


def _bind(lib):
    """Bind argtypes/restypes for the symbols we use."""
    lib.chdb_connect.argtypes = [ctypes.c_int, ctypes.POINTER(ctypes.c_char_p)]
    lib.chdb_connect.restype = ctypes.c_void_p
    lib.chdb_close_conn.argtypes = [ctypes.c_void_p]
    lib.chdb_close_conn.restype = None

    lib.chdb_query_arrow.argtypes = [
        ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_void_p
    ]
    lib.chdb_query_arrow.restype = ctypes.c_void_p

    lib.chdb_stream_query_arrow.argtypes = [
        ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p
    ]
    lib.chdb_stream_query_arrow.restype = ctypes.c_void_p
    lib.chdb_stream_fetch_arrow.argtypes = [
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p
    ]
    lib.chdb_stream_fetch_arrow.restype = ctypes.c_int

    lib.chdb_destroy_query_result.argtypes = [ctypes.c_void_p]
    lib.chdb_destroy_query_result.restype = None
    lib.chdb_result_error.argtypes = [ctypes.c_void_p]
    lib.chdb_result_error.restype = ctypes.c_char_p
    lib.chdb_result_rows_written.argtypes = [ctypes.c_void_p]
    lib.chdb_result_rows_written.restype = ctypes.c_uint64
    lib.chdb_result_column_count.argtypes = [ctypes.c_void_p]
    lib.chdb_result_column_count.restype = ctypes.c_int
    for accessor in (lib.chdb_result_column_name, lib.chdb_result_column_type):
        accessor.argtypes = [ctypes.c_void_p, ctypes.c_int]
        accessor.restype = ctypes.c_char_p

    # Streaming parameter-binding variant; absent when running against an older lib.
    if hasattr(lib, "chdb_stream_query_arrow_with_params"):
        lib.chdb_stream_query_arrow_with_params.argtypes = [
            ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_char_p), ctypes.POINTER(ctypes.c_char_p),
            ctypes.c_size_t,
        ]
        lib.chdb_stream_query_arrow_with_params.restype = ctypes.c_void_p


LIBCHDB = None
if _LIBCHDB_PATH is not None:
    _lib = ctypes.CDLL(_LIBCHDB_PATH)
    if hasattr(_lib, "chdb_query_arrow"):
        LIBCHDB = _lib
        _bind(LIBCHDB)


if sys.platform == "win32" and _LIBCHDB_PATH is None:
    _MISSING_REASON = ("the Windows port does not build libchdb.dll, the C ABI library; "
                       "set CHDB_LIB_PATH to one")
else:
    _MISSING_REASON = (f"libchdb.so with chdb_query_arrow not found "
                       f"(searched {_LIBCHDB_PATH!r})")


@unittest.skipUnless(LIBCHDB is not None, _MISSING_REASON)
class TestArrowCDataOutput(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # chdb_connect() returns chdb_connection* (i.e. chdb_conn**).
        # All other APIs take chdb_connection (chdb_conn*), so we dereference
        # one level when calling them.
        argv = (ctypes.c_char_p * 2)(b"clickhouse", b"--multiquery")
        cls.conn_pp = LIBCHDB.chdb_connect(2, argv)
        assert cls.conn_pp, "chdb_connect failed"
        # Read the inner chdb_connection out of the chdb_connection* slot.
        cls.conn = ctypes.c_void_p.from_address(cls.conn_pp).value

    @classmethod
    def tearDownClass(cls):
        LIBCHDB.chdb_close_conn(cls.conn_pp)

    def _query_arrow_table(self, sql, opts=None):
        """Run sql via the new C ABI and return a pyarrow.Table."""
        stream = ArrowArrayStream()
        # `conn` is a chdb_connection* (pointer-to-pointer-to-struct). We
        # pass it through as-is — the C side dereferences once internally.
        opts_ptr = ctypes.byref(opts) if opts else None
        result = LIBCHDB.chdb_query_arrow(
            self.conn,
            sql.encode("utf-8"),
            ctypes.byref(stream),
            opts_ptr,
        )
        err = LIBCHDB.chdb_result_error(result)
        if err:
            LIBCHDB.chdb_destroy_query_result(result)
            raise RuntimeError(err.decode())

        try:
            stream_ptr = ctypes.addressof(stream)
            reader = pa.RecordBatchReader._import_from_c(stream_ptr)
            return reader.read_all()
        finally:
            LIBCHDB.chdb_destroy_query_result(result)

    def test_integers_value_correctness(self):
        sql = "SELECT number AS n FROM numbers(100)"
        tbl = self._query_arrow_table(sql)
        self.assertEqual(tbl.schema.names, ["n"])
        self.assertEqual(tbl.num_rows, 100)
        flat = tbl.column("n").combine_chunks().to_pylist()
        self.assertEqual(flat, list(range(100)))

    def test_string_default_is_utf8(self):
        sql = "SELECT 'hello' AS s"
        tbl = self._query_arrow_table(sql)
        self.assertEqual(tbl.schema.field(0).type, pa.string())

    def test_string_as_binary_when_disabled(self):
        opts = ChdbArrowOptions(0, 0, 0)  # string_as_string=0
        tbl = self._query_arrow_table("SELECT 'hello' AS s", opts)
        self.assertEqual(tbl.schema.field(0).type, pa.binary())

    def test_json_dynamic_export_as_arrow_json(self):
        tbl = self._query_arrow_table(
            """
            SELECT
                CAST('{"a":1,"b":[2,3]}', 'JSON') AS j,
                CAST(1, 'Dynamic') AS d
            """
        )
        self.assertEqual(_extension_name(tbl.schema.field("j")), "arrow.json")
        self.assertEqual(_extension_name(tbl.schema.field("d")), "arrow.json")
        self.assertEqual(_json_value(tbl.column("j")[0]), {"a": 1, "b": [2, 3]})
        self.assertEqual(_json_value(tbl.column("d")[0]), 1)

    def _query_arrow_with_result(self, sql):
        """Run sql via chdb_query_arrow; return the table and the rows the result says it wrote."""
        stream = ArrowArrayStream()
        result = LIBCHDB.chdb_query_arrow(self.conn, sql.encode("utf-8"), ctypes.byref(stream), None)
        try:
            err = LIBCHDB.chdb_result_error(result)
            if err:
                raise RuntimeError(err.decode())
            table = pa.RecordBatchReader._import_from_c(ctypes.addressof(stream)).read_all()
            return table, LIBCHDB.chdb_result_rows_written(result)
        finally:
            LIBCHDB.chdb_destroy_query_result(result)

    def test_several_statements_give_the_last_result_set(self):
        # Each statement's chunks used to pile up under the last header: rows of
        # the wrong shape, or an out-of-bounds abort when an earlier statement had
        # fewer columns.
        tbl = self._query_arrow_table("SELECT 1 AS x; SELECT 'a' AS y, toDate('2024-01-01') AS z")
        self.assertEqual(tbl.schema.names, ["y", "z"])
        self.assertEqual(tbl.num_rows, 1)
        self.assertEqual(tbl.column("y").to_pylist(), ["a"])
        tbl = self._query_arrow_table("SELECT number AS n FROM numbers(3); SELECT 2 AS m")
        self.assertEqual(tbl.schema.names, ["m"])
        self.assertEqual(tbl.column("m").to_pylist(), [2])

    def test_statement_without_result_set_gives_empty_stream(self):
        # DDL, INSERT and SET used to fail with "Missing result header" after
        # they had run.
        tbl, _ = self._query_arrow_with_result("CREATE TABLE arrow_no_result (x UInt8) ENGINE = Memory")
        self.assertEqual((tbl.num_columns, tbl.num_rows), (0, 0))
        tbl, written = self._query_arrow_with_result("INSERT INTO arrow_no_result VALUES (1), (2)")
        self.assertEqual((tbl.num_columns, tbl.num_rows), (0, 0))
        self.assertEqual(written, 2)
        tbl, _ = self._query_arrow_with_result("SET max_threads = 2")
        self.assertEqual(tbl.num_columns, 0)
        tbl = self._query_arrow_table("SELECT count() AS n FROM arrow_no_result")
        self.assertEqual(tbl.column("n").to_pylist(), [2])
        self._query_arrow_table("DROP TABLE arrow_no_result")

    def test_datetime_is_uint32(self):
        # The new C ABI matches ClickHouse format="ArrowStream" — DateTime
        # exports as raw uint32 (Unix seconds). Callers that want a
        # timezone-tagged timestamp should write toDateTime64 in SQL.
        sql = "SELECT toDateTime('2024-01-02 03:04:05','UTC') AS dt"
        tbl = self._query_arrow_table(sql)
        self.assertEqual(tbl.schema.field(0).type, pa.uint32())

    def _result_columns(self, result):
        return [
            (LIBCHDB.chdb_result_column_name(result, i).decode(), LIBCHDB.chdb_result_column_type(result, i).decode())
            for i in range(LIBCHDB.chdb_result_column_count(result))
        ]

    def _query_arrow_columns(self, sql):
        """Run sql via chdb_query_arrow and return the columns its result reports."""
        stream = ArrowArrayStream()
        result = LIBCHDB.chdb_query_arrow(self.conn, sql.encode("utf-8"), ctypes.byref(stream), None)
        try:
            err = LIBCHDB.chdb_result_error(result)
            if err:
                raise RuntimeError(err.decode())
            pa.RecordBatchReader._import_from_c(ctypes.addressof(stream)).read_all()
            return self._result_columns(result)
        finally:
            LIBCHDB.chdb_destroy_query_result(result)

    def test_result_reports_column_types(self):
        # The Arrow types cannot tell DateTime from UInt32 or Enum8 from Int8;
        # the ClickHouse types the result reports can.
        sql = (
            "SELECT toDateTime('2024-01-02 03:04:05', 'UTC') AS dt, toUInt32(1) AS u, "
            "CAST('b' AS Enum8('a' = 1, 'b' = 2)) AS e, toInt8(1) AS i, "
            "CAST(NULL AS Nullable(Int64)) AS n"
        )
        self.assertEqual(
            self._query_arrow_columns(sql),
            [
                ("dt", "DateTime('UTC')"),
                ("u", "UInt32"),
                ("e", "Enum8('a' = 1, 'b' = 2)"),
                ("i", "Int8"),
                ("n", "Nullable(Int64)"),
            ],
        )

    def test_empty_result_reports_columns(self):
        self.assertEqual(
            self._query_arrow_columns("SELECT number FROM numbers(10) WHERE number > 100"),
            [("number", "UInt64")],
        )

    def test_streaming_reports_columns_after_first_fetch(self):
        stream_result = LIBCHDB.chdb_stream_query_arrow(
            self.conn, b"SELECT number, toString(number) AS s FROM numbers(10)", None)
        try:
            err = LIBCHDB.chdb_result_error(stream_result)
            if err:
                self.fail(err.decode())
            batch = ArrowArrayStream()
            self.assertEqual(LIBCHDB.chdb_stream_fetch_arrow(self.conn, stream_result, ctypes.byref(batch)), 0)
            pa.RecordBatchReader._import_from_c(ctypes.addressof(batch)).read_all()
            self.assertEqual(self._result_columns(stream_result), [("number", "UInt64"), ("s", "String")])
        finally:
            LIBCHDB.chdb_destroy_query_result(stream_result)

    def test_datetime64_maps_to_timestamp(self):
        # The kernel's DateTime64 path produces arrow::timestamp(unit, tz).
        sql = "SELECT toDateTime64('2024-01-02 03:04:05', 0, 'UTC') AS dt"
        tbl = self._query_arrow_table(sql)
        ty = tbl.schema.field(0).type
        self.assertTrue(pa.types.is_timestamp(ty), f"expected timestamp, got {ty}")
        self.assertEqual(ty.unit, "s")
        self.assertEqual(ty.tz, "UTC")

    def test_empty_result(self):
        tbl = self._query_arrow_table(
            "SELECT number FROM numbers(10) WHERE number > 100")
        self.assertEqual(tbl.num_rows, 0)
        self.assertEqual(tbl.schema.names, ["number"])

    def test_low_cardinality_materialized_by_default(self):
        sql = "SELECT toLowCardinality(toString(number % 3)) AS lc FROM numbers(10)"
        tbl = self._query_arrow_table(sql)
        # Default low_cardinality_as_dictionary=0 -> materialized to utf8
        self.assertEqual(tbl.schema.field(0).type, pa.string())

    def test_streaming_total_rows_match(self):
        # Use the streaming API and assert total row count equals materialized path.
        sql = "SELECT number FROM numbers(1000)"
        stream_result = LIBCHDB.chdb_stream_query_arrow(
            self.conn, sql.encode("utf-8"), None)
        err = LIBCHDB.chdb_result_error(stream_result)
        if err:
            LIBCHDB.chdb_destroy_query_result(stream_result)
            self.fail(err.decode())

        try:
            total_rows = 0
            for _ in range(2048):  # safety bound
                batch = ArrowArrayStream()
                state = LIBCHDB.chdb_stream_fetch_arrow(
                    self.conn, stream_result, ctypes.byref(batch))
                if state != 0:
                    break
                ptr = ctypes.addressof(batch)
                reader = pa.RecordBatchReader._import_from_c(ptr)
                tbl = reader.read_all()
                if tbl.num_rows == 0:
                    break
                total_rows += tbl.num_rows
        finally:
            LIBCHDB.chdb_destroy_query_result(stream_result)

        self.assertEqual(total_rows, 1000)

    def test_streaming_with_params_value_roundtrip(self):
        if not hasattr(LIBCHDB, "chdb_stream_query_arrow_with_params"):
            self.skipTest("libchdb lacks chdb_stream_query_arrow_with_params")
        sql = "SELECT number + {off:Int64} AS v FROM numbers({n:UInt64})"
        params = {"off": "100", "n": "1000"}
        names = (ctypes.c_char_p * len(params))(*[k.encode() for k in params])
        values = (ctypes.c_char_p * len(params))(*[v.encode() for v in params.values()])
        stream_result = LIBCHDB.chdb_stream_query_arrow_with_params(
            self.conn, sql.encode("utf-8"), None, names, values, len(params))
        err = LIBCHDB.chdb_result_error(stream_result)
        if err:
            LIBCHDB.chdb_destroy_query_result(stream_result)
            self.fail(err.decode())

        try:
            total_rows = 0
            first_value = None
            for _ in range(2048):
                batch = ArrowArrayStream()
                state = LIBCHDB.chdb_stream_fetch_arrow(
                    self.conn, stream_result, ctypes.byref(batch))
                if state != 0:
                    break
                reader = pa.RecordBatchReader._import_from_c(ctypes.addressof(batch))
                tbl = reader.read_all()
                if tbl.num_rows == 0:
                    break
                if first_value is None:
                    first_value = tbl.column("v")[0].as_py()
                total_rows += tbl.num_rows
        finally:
            LIBCHDB.chdb_destroy_query_result(stream_result)

        self.assertEqual(total_rows, 1000)
        self.assertEqual(first_value, 100)

    def test_streaming_with_params_missing_substitution_errors(self):
        if not hasattr(LIBCHDB, "chdb_stream_query_arrow_with_params"):
            self.skipTest("libchdb lacks chdb_stream_query_arrow_with_params")
        stream_result = LIBCHDB.chdb_stream_query_arrow_with_params(
            self.conn, b"SELECT {x:Int64} AS v", None, None, None, 0)
        try:
            err = LIBCHDB.chdb_result_error(stream_result)
            # Substitution errors may surface at init or on first fetch.
            if not err:
                batch = ArrowArrayStream()
                state = LIBCHDB.chdb_stream_fetch_arrow(
                    self.conn, stream_result, ctypes.byref(batch))
                err = LIBCHDB.chdb_result_error(stream_result)
                self.assertTrue(state != 0 or err)
            self.assertIsNotNone(err)
        finally:
            LIBCHDB.chdb_destroy_query_result(stream_result)


if __name__ == "__main__":
    unittest.main()
