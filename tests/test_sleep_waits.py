#!python3

import time
import unittest

import chdb


class TestSleepWaits(unittest.TestCase):
    # On Windows the engine's sleep returned at once (winpthreads' clock_nanosleep has no
    # CLOCK_MONOTONIC), so sleep() did not wait and every loop that sleeps between polls or
    # retries spun a core.
    def test_sleep_waits(self):
        started = time.monotonic()
        chdb.query("SELECT sleep(0.5)")
        self.assertGreaterEqual(time.monotonic() - started, 0.45)

    def test_sleep_each_row_waits(self):
        started = time.monotonic()
        chdb.query("SELECT sleepEachRow(0.1) FROM numbers(3) SETTINGS max_block_size = 1")
        self.assertGreaterEqual(time.monotonic() - started, 0.27)

    def test_idle_engine_does_not_spin(self):
        chdb.query("SELECT count() FROM numbers(1000000)")
        cpu, wall = time.process_time(), time.monotonic()
        time.sleep(3)
        cpu, wall = time.process_time() - cpu, time.monotonic() - wall
        self.assertLess(cpu, 0.5 * wall, f"{cpu:.2f} s of CPU in {wall:.1f} s idle")


if __name__ == "__main__":
    unittest.main()
