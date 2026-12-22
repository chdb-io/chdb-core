#!python3

import os
import shutil
import tempfile
import unittest

import chdb

ROWS = 20000
# Small segments, so parallel parsing splits the file into many of them.
SETTINGS = "SETTINGS input_format_parallel_parsing = 1, min_chunk_bytes_for_parallel_parsing = 16384"


class TestIssue334(unittest.TestCase):
    """_row_number stays correct after the first parallel parsing segment when the file has a header or skipped rows."""

    @classmethod
    def setUpClass(cls):
        cls.tmp_dir = tempfile.mkdtemp()
        cls.csv = cls._write("t.csv", ",", ["id,pad"])
        cls.csv_with_types = cls._write("types.csv", ",", ["id,pad", "UInt64,String"])
        cls.tsv = cls._write("t.tsv", "\t", ["id\tpad"])
        cls.no_header = cls._write("no_header.csv", ",", [])
        # Every tenth row is skipped: it does not match the regexp, or its id does not parse.
        cls.regexp = cls._write("t.txt", ";", [], skipped="not a row")
        cls.csv_with_errors = cls._write("errors.csv", ",", [], skipped="bad,abcdefghij")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp_dir, ignore_errors=True)

    @classmethod
    def _write(cls, name, sep, header, skipped=None):
        path = os.path.join(cls.tmp_dir, name)
        # newline="": "\n" line ends on Windows too, where text mode writes "\r\n" and TSV refuses "\r".
        with open(path, "w", newline="") as f:
            for line in header:
                f.write(line + "\n")
            for i in range(ROWS):
                f.write((skipped if skipped and i % 10 == 3 else f"{i}{sep}abcdefghij") + "\n")
        # The path goes into SQL string literals, where ClickHouse unescapes backslashes.
        return path.replace(os.sep, "/")

    def _check(self, source, settings="", rows=ROWS):
        sql = f"SELECT count(), countIf(_row_number != id) FROM {source} {SETTINGS}{settings}"
        self.assertEqual(chdb.query(sql, "CSV").bytes().decode().strip(), f"{rows},0")

    def test_csv_with_names(self):
        self._check(f"file('{self.csv}', 'CSVWithNames')")

    def test_csv_with_names_and_types(self):
        self._check(f"file('{self.csv_with_types}', 'CSVWithNamesAndTypes')")

    def test_csv_detected_header(self):
        self._check(f"file('{self.csv}', 'CSV')")

    def test_csv_skip_first_lines(self):
        self._check(
            f"file('{self.csv}', 'CSV', 'id UInt64, pad String')",
            ", input_format_csv_skip_first_lines = 1",
        )

    def test_tsv_with_names(self):
        self._check(f"file('{self.tsv}', 'TSVWithNames')")

    def test_tsv_skip_first_lines(self):
        self._check(
            f"file('{self.tsv}', 'TSV', 'id UInt64, pad String')",
            ", input_format_tsv_skip_first_lines = 1",
        )

    def test_csv_without_header(self):
        self._check(f"file('{self.no_header}', 'CSV', 'id UInt64, pad String')")

    def test_regexp_skip_unmatched(self):
        self._check(
            f"file('{self.regexp}', 'Regexp', 'id UInt64, pad String')",
            ", format_regexp = '([0-9]+);(.*)', format_regexp_escaping_rule = 'Raw', format_regexp_skip_unmatched = 1",
            rows=ROWS - ROWS // 10,
        )

    def test_csv_with_errors(self):
        self._check(
            f"file('{self.csv_with_errors}', 'CSV', 'id UInt64, pad String')",
            f", input_format_allow_errors_num = {ROWS}",
            rows=ROWS - ROWS // 10,
        )

    def test_csv_with_names_max_threads_1(self):
        self._check(f"file('{self.csv}', 'CSVWithNames')", ", max_threads = 1")


if __name__ == "__main__":
    unittest.main()
