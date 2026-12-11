#!python3

import os
import subprocess
import sys
import unittest

import numpy as np
import pandas as pd
import chdb
from chdb import PyReader

_CHDB_PARENT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(chdb.__file__)))


class _Reader(PyReader):
    """Returns every column of `data` in one block."""

    def __init__(self, data, schema):
        self.data = data
        self.schema = schema
        self.done = False
        super().__init__(data)

    def get_schema(self):
        return self.schema

    def read(self, col_names, count):
        if self.done:
            return []
        self.done = True
        return [self.data[c] for c in col_names]


class TestIssue741(unittest.TestCase):
    """Conversion fixes in the Python table function."""

    def test_reversed_views(self):
        columns = {
            "i64": np.arange(5, dtype=np.int64),
            "i32": np.arange(5, dtype=np.int32),
            "u8": np.arange(5, dtype=np.uint8),
            "f64": np.arange(5, dtype=np.float64) / 2,
            "b": np.array([True, False, False, True, False]),
            "s": np.array(["a", "b", "c", "d", "e"], dtype=object),
            "ts": np.arange(5).astype("datetime64[s]").astype("datetime64[ns]"),
        }
        # The explicit dtype keeps pandas 3 from reading the object column as str.
        df = pd.DataFrame({name: pd.Series(arr[::-1], dtype=arr.dtype, copy=False) for name, arr in columns.items()}, copy=False)
        for name in columns:
            self.assertLess(df[name].to_numpy().strides[0], 0, name)
        ret = chdb.query("SELECT * FROM Python(df)", "DataFrame")
        for name in columns:
            self.assertEqual(ret[name].tolist(), df[name].tolist(), name)

    def test_reversed_frame(self):
        df = pd.DataFrame({"a": np.arange(6), "b": np.arange(6) * 10})[::-2]
        ret = chdb.query("SELECT a, b, a + b AS c FROM Python(df)", "DataFrame")
        self.assertEqual(ret["a"].tolist(), [5, 3, 1])
        self.assertEqual(ret["b"].tolist(), [50, 30, 10])
        self.assertEqual(ret["c"].tolist(), [55, 33, 11])
        # Filtered and top-N reads take their own paths through the buffers.
        ret = chdb.query("SELECT a, b FROM Python(df) WHERE b > 10", "DataFrame")
        self.assertEqual(ret["a"].tolist(), [5, 3])
        self.assertEqual(ret["b"].tolist(), [50, 30])
        ret = chdb.query("SELECT a, b FROM Python(df) ORDER BY a LIMIT 2", "DataFrame")
        self.assertEqual(ret["a"].tolist(), [1, 3])
        self.assertEqual(ret["b"].tolist(), [10, 30])

    def test_reversed_masked_and_categorical(self):
        df = pd.DataFrame({
            "n": pd.array([1, None, 3, 4], dtype="Int64"),
            "c": pd.Categorical(["x", "y", "x", "z"]),
        })[::-1]
        self.assertLess(df["n"].array._data.strides[0], 0)
        # The codes are read through .cat.codes, which pandas 3 copies; pandas 2 keeps them reversed.
        ret = chdb.query("SELECT n, n IS NULL AS null, c FROM Python(df)", "DataFrame")
        self.assertEqual(ret["n"].fillna(-1).tolist(), [4, 3, -1, 1])
        self.assertEqual(ret["null"].tolist(), [False, False, True, False])
        self.assertEqual(ret["c"].tolist(), ["z", "x", "y", "x"])
        ret = chdb.query("SELECT n, c FROM Python(df) WHERE c != 'y'", "DataFrame")
        self.assertEqual(ret["n"].tolist(), [4, 3, 1])
        self.assertEqual(ret["c"].tolist(), ["z", "x", "x"])

    def test_reversed_views_in_dict(self):
        data = {"i": np.arange(4)[::-1], "f": np.arange(4, dtype=np.float32)[::-1]}
        ret = chdb.query("SELECT i, f FROM Python(data)", "DataFrame")
        self.assertEqual(ret["i"].tolist(), [3, 2, 1, 0])
        self.assertEqual(ret["f"].tolist(), [3.0, 2.0, 1.0, 0.0])

    def test_pyreader_strided_arrays(self):
        # On pandas 3, Series.values of "ser" is a new read-only view on every call.
        data = {
            "rev": np.arange(6)[::-1],
            "step": np.arange(12)[::2],
            "f": np.arange(6, dtype=np.float64)[::-1],
            "ser": pd.Series(np.arange(6)[::-1], copy=False),
        }
        reader = _Reader(data, [("rev", "int64"), ("step", "int64"), ("f", "float64"), ("ser", "int64")])
        ret = chdb.query("SELECT rev, step, f, ser FROM Python(reader)", "DataFrame")
        self.assertEqual(ret["rev"].tolist(), [5, 4, 3, 2, 1, 0])
        self.assertEqual(ret["step"].tolist(), [0, 2, 4, 6, 8, 10])
        self.assertEqual(ret["f"].tolist(), [5.0, 4.0, 3.0, 2.0, 1.0, 0.0])
        self.assertEqual(ret["ser"].tolist(), [5, 4, 3, 2, 1, 0])

    def test_pyreader_none_in_non_nullable_column(self):
        for values, type_name in (
            ([1, None, 3], "int64"),
            ([1.5, None, 3.5], "float64"),
            (["x", None, "z"], "str"),
            ([True, None, False], "bool"),
        ):
            reader = _Reader({"a": values}, [("a", type_name)])
            with self.assertRaisesRegex(Exception, "Cannot read None into a column of type .*, which is not Nullable"):
                chdb.query("SELECT a FROM Python(reader)", "DataFrame")

    def test_pandas_cannot_be_imported(self):
        # pandas present in sys.modules as None makes every import of it fail.
        script = f"""
import sys
sys.modules["pandas"] = None
sys.path.insert(0, {_CHDB_PARENT_DIR!r})
import chdb

data = {{"a": [1, 2, 3], "b": ["x", "y", "z"]}}
print(chdb.query("SELECT a, b FROM Python(data) ORDER BY a", "CSV").bytes())

data = {{"a": [1, None, 3]}}
try:
    chdb.query("SELECT a FROM Python(data)", "CSV")
except Exception as e:
    print("ERROR", "which is not Nullable" in str(e))
"""
        proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=300)
        self.assertEqual(proc.returncode, 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}")
        self.assertEqual(proc.stdout.splitlines(), ["b'1,\"x\"\\n2,\"y\"\\n3,\"z\"\\n'", "ERROR True"])


if __name__ == "__main__":
    unittest.main()
