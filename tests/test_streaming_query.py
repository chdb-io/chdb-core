#!python3

import json
import time
import shutil
import unittest
import threading
from chdb import session
import chdb

test_streaming_query_dir = ".tmp_test_streaming_query"
result_counter_streaming1 = 0
result_counter_streaming2 = 0
result_counter_normal1 = 0
result_counter_normal2 = 0
insert_counter = 0
stop_event = threading.Event()

class TestStreamingQuery(unittest.TestCase):
    def setUp(self) -> None:
        shutil.rmtree(test_streaming_query_dir, ignore_errors=True)
        self.sess = session.Session(test_streaming_query_dir)
        return super().setUp()

    def tearDown(self) -> None:
        self.sess.close()
        shutil.rmtree(test_streaming_query_dir, ignore_errors=True)
        return super().tearDown()

    def test_streaming_query_with_session(self):
        self.sess.query("CREATE DATABASE IF NOT EXISTS test")
        self.sess.query("USE test")
        self.sess.query("CREATE TABLE IF NOT EXISTS streaming_test (id Int64) ENGINE = MergeTree() ORDER BY id")
        self.sess.query("INSERT INTO streaming_test SELECT number FROM numbers(1000000)")

        total_rows = 0
        with self.sess.send_query("SELECT * FROM streaming_test", "CSVWITHNAMES") as stream:
            for chunk in stream:
                rows = chunk.data().split('\n')
                total_rows += len(rows) - 2
                # print(f"Chunk received {len(rows) - 2} rows")
        self.assertEqual(total_rows, 1000000)

        self.sess.query("INSERT INTO streaming_test VALUES (1000001)")
        result = self.sess.query("SELECT * FROM streaming_test", "CSVWITHNAMES")
        self.assertEqual(result.rows_read(), 1000001)

        stream = self.sess.send_query("SELECT * FROM streaming_test WHERE id > 999999", "CSVWITHNAMES")
        chunks = list(stream)
        self.assertEqual(len(chunks), 1)
        self.assertIn("1000001", chunks[0].data())

        with self.assertRaises(Exception):
            ret = self.sess.send_query("SELECT * FROM streaming_test;SELECT * FROM streaming_test", "CSVWITHNAMES")
        with self.assertRaises(Exception):
            ret = self.sess.send_query("INSERT INTO streaming_test SELECT number FROM numbers(1000000)", "CSVWITHNAMES")
        with self.assertRaises(Exception):
            ret = self.sess.send_query("SELECT * FROM streaming_test;SELECT * FROM streaming_test", "CSVWITHNAMES")

    def test_streaming_query_with_connection(self):
        self.sess.close()
        conn = chdb.connect(":memory:")
        total_rows = 0
        with conn.send_query("SELECT * FROM numbers(200000)") as stream:
            for chunk in stream:
                total_rows += chunk.rows_read()
        self.assertEqual(total_rows, 200000)
        conn.close()
        self.sess = session.Session(test_streaming_query_dir)

    def test_streaming_query_without_rows_keeps_the_header(self):
        sql = "SELECT number AS id, 'a' AS name FROM numbers(0)"
        with self.sess.send_query(sql, "CSVWithNames") as stream:
            chunks = [(chunk.rows_read(), chunk.data()) for chunk in stream]
            self.assertIsNone(stream.fetch())
        self.assertEqual(chunks, [(0, '"id","name"\n')])
        self.assertEqual(chunks[0][1], self.sess.query(sql, "CSVWithNames").data())

        # CSV writes nothing without rows, so there is no chunk at all.
        with self.sess.send_query(sql, "CSV") as stream:
            self.assertIsNone(stream.fetch())

    def test_streaming_query_keeps_the_totals_and_extremes(self):
        sql = (
            "SELECT number % 2 AS k, sum(number) AS s FROM numbers(10) "
            "GROUP BY k WITH TOTALS ORDER BY k SETTINGS extremes = 1"
        )
        with self.sess.send_query(sql, "JSONCompact") as stream:
            chunks = [(chunk.rows_read(), json.loads(chunk.data())) for chunk in stream]
        self.assertEqual(sum(rows for rows, _ in chunks), 2)
        self.assertEqual([row for _, doc in chunks for row in doc["data"]], [[0, 20], [1, 25]])
        rows, last = chunks[-1]
        self.assertEqual(rows, 0)
        self.assertEqual(last["totals"], [0, 45])
        self.assertEqual(last["extremes"], {"min": [0, 20], "max": [1, 25]})

    def test_large_table(self):
        # Test querying extremely large dataset (1 billion rows)
        # with stable memory usage around 56MB
        total_rows = 0
        with self.sess.send_query("SELECT * FROM numbers(1073741824)", "CSVWITHNAMES") as stream:
            for chunk in stream:
                total_rows += chunk.rows_read()
        self.assertEqual(total_rows, 1073741824)

    def test_streaming_query_applies_date_time_output_format_iso(self):
        # chdb-core #143: a query-level `SETTINGS date_time_output_format = 'iso'`
        # must be applied to the CLIENT-SIDE output format of a STREAMING query,
        # exactly as it already is for a materialized query. Before the fix the
        # streaming path rolled the query settings back to defaults before the
        # output format was created at fetch time, so a DateTime64 was emitted in
        # the default form ("2025-12-19 13:52:04.496187") instead of the ISO form
        # with a `T` separator and trailing `Z` ("2025-12-19T13:52:04.496187Z").
        iso_query = (
            "SELECT toDateTime64('2025-12-19 13:52:04.496187', 6, 'UTC') AS ts "
            "SETTINGS date_time_output_format = 'iso'"
        )
        # CSVWITHNAMES: quoted header line, then the quoted value + trailing newline.
        expected_iso = '"ts"\n"2025-12-19T13:52:04.496187Z"\n'
        expected_default = '"ts"\n"2025-12-19 13:52:04.496187"\n'

        # Control: the materialized (non-streaming) path already honors the SETTINGS.
        materialized = self.sess.query(iso_query, "CSVWITHNAMES").data()
        self.assertEqual(materialized, expected_iso)

        # The bug: the streaming path must produce the SAME ISO-formatted output.
        chunks = list(self.sess.send_query(iso_query, "CSVWITHNAMES"))
        self.assertEqual(len(chunks), 1)
        streaming = chunks[0].data()
        # Specific checks first for clearer failure diagnostics, then exact match.
        self.assertIn("2025-12-19T13:52:04.496187Z", streaming)
        self.assertNotIn("2025-12-19 13:52:04.496187", streaming)
        self.assertEqual(streaming, expected_iso)

        # Parity: the streaming and materialized paths must agree exactly.
        self.assertEqual(streaming, materialized)

        # Guard against setting leakage: a subsequent streaming query with no
        # SETTINGS clause must fall back to the default (non-ISO) form.
        default_query = "SELECT toDateTime64('2025-12-19 13:52:04.496187', 6, 'UTC') AS ts"
        default_chunks = list(self.sess.send_query(default_query, "CSVWITHNAMES"))
        self.assertEqual(len(default_chunks), 1)
        self.assertEqual(default_chunks[0].data(), expected_default)

    def test_cancel_streaming_query(self):
        self.sess.query("CREATE DATABASE IF NOT EXISTS test")
        self.sess.query("USE test")
        self.sess.query("CREATE TABLE IF NOT EXISTS cancel_streaming_test (id Int64) ENGINE = MergeTree() ORDER BY id")
        self.sess.query("INSERT INTO cancel_streaming_test SELECT number FROM numbers(10000)")

        stream_result =  self.sess.send_query("SELECT * FROM cancel_streaming_test", "CSVWITHNAMES")
        stream_result.cancel()

        result = self.sess.query("SELECT * FROM cancel_streaming_test", "CSVWITHNAMES")
        self.assertEqual(result.rows_read(), 10000)

        stream_result = self.sess.send_query("SELECT * FROM cancel_streaming_test", "CSVWITHNAMES")
        chunks = list(stream_result)
        self.assertEqual(len(chunks), 1)

        result = self.sess.query("SELECT * FROM cancel_streaming_test", "CSVWITHNAMES")
        self.assertEqual(result.rows_read(), 10000)

        stream_result = self.sess.send_query("SELECT * FROM cancel_streaming_test", "CSVWITHNAMES")

    def streaming_worker1(self):
        global result_counter_streaming1
        # Create a separate session for this thread
        worker_sess = session.Session(test_streaming_query_dir)
        worker_sess.query("USE test")
        try:
            query_count = 0
            while not stop_event.is_set():
                query_count += 1
                if query_count % 10 == 0:
                    with self.assertRaises(Exception):
                        ret = worker_sess.send_query("SELECT * FROM streaming_test2;SELECT * FROM streaming_test2", "CSVWITHNAMES")

                if query_count % 10 == 1:
                    ret = worker_sess.send_query("SELECT * FROM streaming_test2;", "CSVWITHNAMES")
                    ret.cancel()

                stream = worker_sess.send_query("SELECT * FROM streaming_test2", "CSVWITHNAMES")
                for chunk in stream:
                    result_counter_streaming1 += chunk.rows_read()
        finally:
            worker_sess.close()

    def streaming_worker2(self):
        global result_counter_streaming2
        # Create a separate session for this thread
        worker_sess = session.Session(test_streaming_query_dir)
        worker_sess.query("USE test")
        try:
            query_count = 0
            while not stop_event.is_set():
                query_count += 1
                if query_count % 10 == 0:
                    with self.assertRaises(Exception):
                        ret = worker_sess.send_query("SELECT * FROM streaming_test2;SELECT * FROM streaming_test2", "CSVWITHNAMES")

                if query_count % 10 == 2:
                    ret = worker_sess.send_query("SELECT * FROM streaming_test2;", "CSVWITHNAMES")
                    ret.cancel()

                stream = worker_sess.send_query("SELECT * FROM streaming_test2", "CSVWITHNAMES")
                for chunk in stream:
                    result_counter_streaming2 += chunk.rows_read()
        finally:
            worker_sess.close()

    def normal_query_worker1(self):
        global result_counter_normal1
        # Create a separate session for this thread
        worker_sess = session.Session(test_streaming_query_dir)
        worker_sess.query("USE test")
        try:
            query_count = 0
            while not stop_event.is_set():
                query_count += 1
                if query_count % 10 == 0:
                    with self.assertRaises(Exception):
                        ret = worker_sess.send_query("SELECT * FROM streaming_test2;SELECT * FROM streaming_test2", "CSVWITHNAMES")

                if query_count % 10 == 3:
                    ret = worker_sess.send_query("SELECT * FROM streaming_test2;", "CSVWITHNAMES")
                    ret.cancel()

                result = worker_sess.query("SELECT * FROM streaming_test2", "CSVWITHNAMES")
                result_counter_normal1 += result.rows_read()
        finally:
            worker_sess.close()

    def normal_query_worker2(self):
        global result_counter_normal2
        # Create a separate session for this thread
        worker_sess = session.Session(test_streaming_query_dir)
        worker_sess.query("USE test")
        try:
            query_count = 0
            while not stop_event.is_set():
                query_count += 1
                if query_count % 10 == 0:
                    with self.assertRaises(Exception):
                        ret = worker_sess.send_query("SELECT * FROM streaming_test2;SELECT * FROM streaming_test2", "CSVWITHNAMES")

                if query_count % 10 == 4:
                    ret = worker_sess.send_query("SELECT * FROM streaming_test2;", "CSVWITHNAMES")
                    ret.cancel()

                result = worker_sess.query("SELECT * FROM streaming_test2", "CSVWITHNAMES")
                result_counter_normal2 += result.rows_read()
        finally:
            worker_sess.close()

    def normal_insert_worker(self):
        global insert_counter
        # Create a separate session for this thread
        worker_sess = session.Session(test_streaming_query_dir)
        worker_sess.query("USE test")
        try:
            query_count = 0
            i = 500000
            while not stop_event.is_set():
                query_count += 1
                if query_count % 10 == 0:
                    with self.assertRaises(Exception):
                        ret = worker_sess.send_query("SELECT * FROM streaming_test2;SELECT * FROM streaming_test2", "CSVWITHNAMES")

                if query_count % 10 == 5:
                    ret = worker_sess.send_query("SELECT * FROM streaming_test2;", "CSVWITHNAMES")
                    ret.cancel()

                worker_sess.query(f"INSERT INTO streaming_test2 VALUES ({i})")
                insert_counter += 1
                i += 1
        finally:
            worker_sess.close()

    def test_multi_thread_streaming_query(self):
        self.sess.query("CREATE DATABASE IF NOT EXISTS test")
        self.sess.query("USE test")
        self.sess.query("CREATE TABLE IF NOT EXISTS streaming_test2 (id Int64) ENGINE = MergeTree() ORDER BY id")
        self.sess.query("INSERT INTO streaming_test2 SELECT number FROM numbers(500000)")

        threads = [
            threading.Thread(target=self.streaming_worker1),
            threading.Thread(target=self.streaming_worker2),
            threading.Thread(target=self.normal_query_worker1),
            threading.Thread(target=self.normal_query_worker2),
            threading.Thread(target=self.normal_insert_worker)
        ]

        for t in threads:
            t.start()

        time.sleep(10)
        stop_event.set()

        for t in threads:
            t.join()

        print(f"Total inserted rows: {insert_counter}")
        print(f"Total normal selected rows1: {result_counter_normal1}")
        print(f"Total normal selected rows2: {result_counter_normal2}")
        print(f"Total streaming selected rows1: {result_counter_streaming1}")
        print(f"Total streaming selected rows2: {result_counter_streaming2}")

        self.assertGreater(result_counter_normal1, 500000)
        self.assertGreater(result_counter_normal2, 500000)
        self.assertGreater(result_counter_streaming1, 500000)
        self.assertGreater(result_counter_streaming2, 500000)

        final_count = self.sess.query("SELECT count() FROM streaming_test2", "CSV").data().strip()
        self.assertEqual(int(final_count), 500000 + insert_counter)

if __name__ == "__main__":
    shutil.rmtree(test_streaming_query_dir, ignore_errors=True)
    unittest.main()
