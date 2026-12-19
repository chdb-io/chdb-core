#!python3

import unittest

import chdb

# A `:memory:` engine, the one chdb.query() uses, creates its temporary directory only when a query
# spills to it. External aggregation and the joins that spill (partial merge, grace hash) wrote their spill
# files without creating the directory, so a query that spilled failed with "Cannot open file .../tmp/tmp...:
# No such file or directory". External sorting created it and kept working.
GROUP_BY = (
    "SELECT count() FROM (SELECT number % 500000 AS k, count() FROM numbers(2000000) GROUP BY k) "
    "SETTINGS max_bytes_before_external_group_by = 1000000, max_bytes_ratio_before_external_group_by = 0"
)
PARTIAL_MERGE_JOIN = (
    "SELECT count() FROM numbers(2000000) AS a JOIN numbers(1000000) AS b ON a.number = b.number "
    "SETTINGS join_algorithm = 'partial_merge', max_bytes_in_join = 1000000"
)
SORT = (
    "SELECT number FROM numbers(3000000) ORDER BY number DESC LIMIT 1 "
    "SETTINGS max_bytes_before_external_sort = 1000000, max_bytes_ratio_before_external_sort = 0"
)


class TestMemoryEngineSpill(unittest.TestCase):
    def test_group_by_spills(self):
        self.assertEqual(str(chdb.query(GROUP_BY, "TSV")).strip(), "500000")

    def test_partial_merge_join_spills(self):
        self.assertEqual(str(chdb.query(PARTIAL_MERGE_JOIN, "TSV")).strip(), "1000000")

    def test_sort_spills(self):
        self.assertEqual(str(chdb.query(SORT, "TSV")).strip(), "2999999")

    def test_group_by_spills_in_a_memory_connection(self):
        conn = chdb.connect(":memory:")
        try:
            self.assertEqual(str(conn.query(GROUP_BY, "TSV")).strip(), "500000")
            self.assertEqual(str(conn.query(GROUP_BY, "TSV")).strip(), "500000")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
