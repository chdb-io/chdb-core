#!/usr/bin/env python3
"""Python(df) reads pandas ArrowDtype (dtype_backend="pyarrow") columns.

An ArrowDtype column gets the ClickHouse type that the same Arrow type gets in
a pyarrow.Table, and its values go through the same Arrow conversion, so
Python(df) and Python(tbl) return the same result for every type, including
the decimal, date, binary and nested ones that converting to a NumPy-backed
dtype first turns into strings. The frame stays a pandas DataFrame, so _row_id,
PREWHERE and the ORDER BY ... LIMIT pushdown keep working.
"""

import datetime
import decimal
import os
import tempfile
import unittest

import pandas as pd

import chdb

try:
    import pyarrow as pa
    import pyarrow.parquet as pq

    HAS_PYARROW = True
except ImportError:
    HAS_PYARROW = False


def arrow_frame(columns):
    """A DataFrame whose columns are ArrowDtype columns holding the given pyarrow arrays."""
    return pd.DataFrame({name: pd.arrays.ArrowExtensionArray(values) for name, values in columns.items()})


def run(sql, data):  # noqa: ARG001 -- data is referenced by Python(data) in the SQL
    return chdb.query(sql, "JSONEachRow").bytes()


@unittest.skipUnless(HAS_PYARROW, "needs pyarrow")
class TestDataFrameArrowDtype(unittest.TestCase):
    def test_types_match_the_pyarrow_table_path(self):
        utc = datetime.timezone.utc
        arrays = {
            "int8": pa.array([1, None, -3], pa.int8()),
            "uint64": pa.array([1, None, 2**64 - 1], pa.uint64()),
            "float32": pa.array([1.5, None, 3.5], pa.float32()),
            "float64": pa.array([1.5, None, float("nan")], pa.float64()),
            "bool": pa.array([True, None, False]),
            "string": pa.array(["x", None, "中文"]),
            "large_string": pa.array(["x", None, "y"], pa.large_string()),
            "binary": pa.array([b"ab", None, b"\x00\xff"]),
            "fixed_size_binary": pa.array([b"ab", None, b"cd"], pa.binary(2)),
            "decimal128": pa.array([decimal.Decimal("1.25"), None, decimal.Decimal("-3.50")], pa.decimal128(10, 2)),
            "decimal256": pa.array([decimal.Decimal("1.5"), None, decimal.Decimal("-2.5")], pa.decimal256(40, 1)),
            "date32": pa.array([datetime.date(2020, 1, 1), None, datetime.date(1970, 1, 2)], pa.date32()),
            "timestamp": pa.array([datetime.datetime(2024, 1, 2, 3, 4, 5, 6), None, datetime.datetime(1970, 1, 1)], pa.timestamp("us")),
            "timestamp_utc": pa.array(
                [datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=utc), None, datetime.datetime(1970, 1, 1, tzinfo=utc)],
                pa.timestamp("us", tz="UTC"),
            ),
            "time64": pa.array([datetime.time(1, 2, 3, 4), None, datetime.time(0)], pa.time64("us")),
            "duration": pa.array([datetime.timedelta(days=1), None, datetime.timedelta(microseconds=5)], pa.duration("us")),
            "dictionary": pa.array(["a", None, "a"]).dictionary_encode(),
            "list": pa.array([[1, 2], None, []], pa.list_(pa.int64())),
            "large_list": pa.array([[1], None, [2, 3]], pa.large_list(pa.int64())),
            "struct": pa.array([{"a": 1, "b": "x"}, None, {"a": 3, "b": None}], pa.struct([("a", pa.int64()), ("b", pa.string())])),
            "map": pa.array([[("k", 1)], None, []], pa.map_(pa.string(), pa.int64())),
        }
        for name, values in arrays.items():
            with self.subTest(type=name):
                df = arrow_frame({"c": values})
                self.assertIsInstance(df["c"].dtype, pd.ArrowDtype)
                tbl = pa.table({"c": values})
                sql = "SELECT toTypeName(c) AS t, c FROM Python(data)"
                self.assertEqual(run(sql, df), run(sql, tbl))

    def test_values_and_nulls(self):
        df = arrow_frame(
            {
                "n": pa.array([1, None, 3], pa.int64()),
                "d": pa.array([decimal.Decimal("1.25"), decimal.Decimal("2.50"), None], pa.decimal128(10, 2)),
                "s": pa.array(["a", None, "c"]),
            }
        )
        res = chdb.query(
            "SELECT sum(n), countIf(n IS NULL), sum(d), toTypeName(sum(d)), countIf(s IS NULL) FROM Python(df)",
            "CSV",
        )
        self.assertEqual(str(res), '4,1,3.75,"Nullable(Decimal(38, 2))",1\n')

    def test_mixed_frame_with_filter_order_limit_and_row_id(self):
        # Nine output columns make the ORDER BY ... LIMIT pushdown apply. Python(tbl) has no
        # pushdown, so its result is the reference.
        n = 50000
        numbers = list(range(n))
        words = ["w%d" % (i % 3000) for i in numbers]
        df = pd.DataFrame(
            {
                "id": numbers,
                "a": pd.arrays.ArrowExtensionArray(pa.array(numbers, pa.int64())),
                "b": pd.arrays.ArrowExtensionArray(pa.array([str(i) for i in numbers])),
                "c": pd.arrays.ArrowExtensionArray(pa.array([None if i % 7 == 0 else i * 0.5 for i in numbers])),
                "d": pd.arrays.ArrowExtensionArray(pa.array([decimal.Decimal(i) / 100 for i in numbers], pa.decimal128(12, 2))),
                "e": [float(i) for i in numbers],
                "f": pd.arrays.ArrowExtensionArray(pa.array([[i, i + 1] for i in numbers], pa.list_(pa.int32()))),
                "g": pd.arrays.ArrowExtensionArray(pa.array([datetime.date(2020, 1, 1) + datetime.timedelta(days=i % 1000) for i in numbers])),
                # Every chunk has its own dictionary.
                "h": pd.arrays.ArrowExtensionArray(
                    pa.chunked_array([pa.array(words[i : i + 1000]).dictionary_encode() for i in range(0, n, 1000)])
                ),
            }
        )
        tbl = pa.Table.from_pandas(df, preserve_index=False)
        sql = "SELECT * FROM Python(data) WHERE b LIKE '%99%' AND c IS NOT NULL ORDER BY a DESC LIMIT 5"
        self.assertEqual(run(sql, df), run(sql, tbl))

        res = chdb.query(
            "SELECT _row_id, a, b, f, h FROM Python(df) WHERE a IN (0, 12345, 49999) ORDER BY _row_id",
            "CSV",
        )
        self.assertEqual(
            str(res),
            '0,0,"0","[0,1]","w0"\n12345,12345,"12345","[12345,12346]","w345"\n49999,49999,"49999","[49999,50000]","w1999"\n',
        )

        res = chdb.query("SELECT sum(a), sum(d), count(c), max(g), uniqExact(h) FROM Python(df)", "CSV")
        self.assertEqual(str(res), '1249975000,12499750,42857,"2022-09-26",3000\n')

    def test_blocks_spanning_many_chunks(self):
        # 997-row chunks: every block of the scan spans many chunks, and the dictionary
        # columns must not mix up the indices of one chunk with another's dictionary.
        n = 150000
        size = 997
        words = ["w%d" % (i % 5000) for i in range(n)]
        parts = [(i, min(i + size, n)) for i in range(0, n, size)]
        columns = {
            "id": pa.chunked_array([pa.array(range(b, e), pa.int64()) for b, e in parts]),
            "own_dictionary": pa.chunked_array([pa.array(words[b:e]).dictionary_encode() for b, e in parts]),
            "shared_dictionary": pa.chunked_array([pa.array(words[b:e]) for b, e in parts]).dictionary_encode(),
            "string": pa.chunked_array([pa.array(words[b:e]) for b, e in parts]),
            "list": pa.chunked_array([pa.array([[i, None] if i % 5 else None for i in range(b, e)], pa.list_(pa.int64())) for b, e in parts]),
            "struct": pa.chunked_array(
                [pa.array([{"x": i, "y": words[i]} for i in range(b, e)], pa.struct([("x", pa.int64()), ("y", pa.string())])) for b, e in parts]
            ),
        }
        df = pd.DataFrame({name: pd.arrays.ArrowExtensionArray(values) for name, values in columns.items()})
        tbl = pa.table(columns)
        sql = "SELECT * FROM Python(data) ORDER BY id"
        self.assertEqual(run(sql, df), run(sql, tbl))
        res = chdb.query(
            "SELECT uniqExact(own_dictionary), uniqExact(shared_dictionary), countIf(own_dictionary = shared_dictionary) "
            "FROM Python(df)",
            "CSV",
        )
        self.assertEqual(str(res), "5000,5000,150000\n")

    def test_chunked_and_sliced_arrays(self):
        chunked = pa.chunked_array([pa.array([1, 2, 3, 4]).slice(1, 2), pa.array([], pa.int64()), pa.array([5, None, 7])])
        df = pd.DataFrame({"v": pd.arrays.ArrowExtensionArray(chunked)})
        res = chdb.query("SELECT v FROM Python(df) ORDER BY _row_id", "CSV")
        self.assertEqual(str(res), "2\n3\n5\n\\N\n7\n")

    def test_many_blocks_and_streams(self):
        n = 300000
        chunks = [pa.array(range(start, min(start + 70000, n)), pa.int64()) for start in range(0, n, 70000)]
        df = pd.DataFrame({"v": pd.arrays.ArrowExtensionArray(pa.chunked_array(chunks))})
        res = chdb.query("SELECT sum(v), count(), min(v), max(v) FROM Python(df) SETTINGS max_threads = 4", "CSV")
        self.assertEqual(str(res), f"{n * (n - 1) // 2},{n},0,{n - 1}\n")

    def test_read_parquet_with_pyarrow_backend(self):
        tbl = pa.table(
            {
                "id": pa.array([1, 2, 3], pa.int32()),
                "name": pa.array(["a", None, "中文"]),
                "price": pa.array([decimal.Decimal("9.99"), None, decimal.Decimal("0.01")], pa.decimal128(5, 2)),
                "day": pa.array([datetime.date(2024, 2, 29), datetime.date(1999, 12, 31), None]),
                "tags": pa.array([["x"], [], None], pa.list_(pa.string())),
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "data.parquet")
            pq.write_table(tbl, path, row_group_size=2)  # read back as two chunks
            df = pd.read_parquet(path, dtype_backend="pyarrow")
        self.assertTrue(all(isinstance(dtype, pd.ArrowDtype) for dtype in df.dtypes))
        sql = "SELECT * FROM Python(data) ORDER BY id"
        self.assertEqual(run(sql, df), run(sql, tbl))

    def test_empty_frame(self):
        df = arrow_frame({"v": pa.array([], pa.int64())})
        res = chdb.query("SELECT count(), toTypeName(any(v)) FROM Python(df)", "CSV")
        self.assertEqual(str(res), '0,"Nullable(Int64)"\n')

    def test_unsupported_arrow_type_names_the_column(self):
        df = pd.DataFrame(
            {
                "ok": [1],
                "bad": pd.arrays.ArrowExtensionArray(pa.array([pa.MonthDayNano([1, 2, 3])], pa.month_day_nano_interval())),
            }
        )
        with self.assertRaises((chdb.ChdbError, RuntimeError)) as ctx:
            chdb.query("SELECT * FROM Python(df)", "CSV")
        msg = str(ctx.exception)
        self.assertIn("'bad'", msg)
        self.assertIn(str(df["bad"].dtype), msg)
        self.assertNotIn("not found in the Python environment", msg)

        # The setting that skips such columns of a pyarrow.Table skips them here too.
        tbl = pa.table({"ok": [1], "bad": df["bad"].array._pa_array})
        sql = "SELECT * FROM Python(data) SETTINGS input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference = 1"
        self.assertEqual(run(sql, df), b'{"ok":1}\n')
        self.assertEqual(run(sql, df), run(sql, tbl))


if __name__ == "__main__":
    unittest.main(verbosity=2)
