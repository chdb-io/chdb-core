#!python3

import subprocess
import sys
import unittest

# Closing the last connection stops the engine, and the next connection starts a new one.
# Whatever a stopped engine leaves allocated adds up in the host process.
#
# Up to v26.11 the engine's ContextSharedPart was never destroyed. Once a query had run it held
# the user's ProfileEvents counters, which have one row per CPU: 425 KB per restart were measured
# on 32 CPUs with v26.9.0, or 2.5 GB after 5000 restarts. test_engine_start_leak_budget in
# examples/chdbAsanRegressionTest.c only measures AddressSanitizer builds; this one measures
# the shipped build, through jemalloc's own count of live bytes (RSS also has pages jemalloc
# keeps for reuse).
#
# The connections are explicit: the chdb package's chdb.query() keeps pooled in-memory
# connections, so a loop over it does not restart the engine.

# Without a leak the count settles within a few KB per cycle. Without a query the leak was
# still 22 KB per cycle.
BUDGET_KB_PER_CYCLE = 16

# In a process of its own: a connection another test holds open would keep one engine running.
CHILD = """
import sys
import chdb

def run(*queries):
    conn = chdb.connect(":memory:")
    results = [str(conn.query(query, "CSV")) for query in queries]
    conn.close()
    return results

def live_kb():
    rows, = run("SELECT count(), sum(toInt64(size) * (allocations - deallocations)) FROM system.jemalloc_bins")
    count, live = rows.strip().split(",")
    if int(count) == 0:
        print("no jemalloc")
        sys.exit(0)
    return int(live) / 1024

def cycles(n):
    for _ in range(n):
        {cycle}

cycles(300)
growth = []
for _ in range(2):
    before = live_kb()
    cycles(300)
    growth.append((live_kb() - before) / 300)
print("growth", min(growth))
"""


class TestEngineRestartMemory(unittest.TestCase):
    def check(self, cycle):
        result = subprocess.run(
            [sys.executable, "-c", CHILD.format(cycle=cycle)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=600,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        if "no jemalloc" in result.stdout:
            self.skipTest("the engine is built without jemalloc")
        # A leak grows in every window; one-time caches filling up do not.
        growth = float(result.stdout.split("growth")[1])
        self.assertLess(growth, BUDGET_KB_PER_CYCLE, "KB left allocated by every engine restart")

    def test_query_per_engine(self):
        self.check("run('SELECT 1')")

    def test_connection_without_query(self):
        self.check("run()")


if __name__ == "__main__":
    unittest.main()
