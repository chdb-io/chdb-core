#!/usr/bin/env python3
"""import chdb raises ImportError on an x86-64 CPU without AVX2.

The x86-64 builds target x86-64-v3, and on a CPU without AVX2 loading the module
ends the process with an illegal instruction, so chdb checks the CPU before it
loads anything.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import chdb

PACKAGE_DIR = os.path.dirname(os.path.abspath(chdb.__file__))
X86_64 = sys.platform == "win32" or os.uname().machine == "x86_64"

# Runs `import chdb` with /proc/cpuinfo listing an x86-64-v2 CPU.
IMPORT_WITHOUT_AVX2 = r"""
import io
real_open = io.open
def fake_open(file, *args, **kwargs):
    if file == "/proc/cpuinfo":
        return io.StringIO("processor\t: 0\nflags\t\t: fpu sse sse2 ssse3 sse4_1 sse4_2 popcnt avx\n")
    return real_open(file, *args, **kwargs)
io.open = fake_open
import chdb
"""


@unittest.skipUnless(X86_64, "x86-64 only")
class TestCpuRequirement(unittest.TestCase):
    def test_detects_avx2(self):
        # This machine loaded the module, so it has AVX2.
        self.assertIs(chdb._cpu_has_avx2(), True)
        self.assertIsNone(chdb._unsupported_cpu_error())

    @unittest.skipUnless(sys.platform == "linux", "reads /proc/cpuinfo")
    def test_import_raises_import_error_without_avx2(self):
        with tempfile.TemporaryDirectory() as root:
            # The package's top-level Python files, and empty stand-ins for its binaries:
            # the check runs before anything is loaded.
            package = os.path.join(root, "chdb")
            os.mkdir(package)
            for name in os.listdir(PACKAGE_DIR):
                source = os.path.join(PACKAGE_DIR, name)
                if not os.path.isfile(source):
                    continue
                if name.endswith(".py"):
                    shutil.copy2(source, package)
                else:
                    open(os.path.join(package, name), "wb").close()
            proc = subprocess.run(
                [sys.executable, "-c", IMPORT_WITHOUT_AVX2],
                cwd=root,
                env=dict(os.environ, PYTHONPATH=root),
                capture_output=True,
                text=True,
                timeout=300,
            )
        self.assertNotEqual(proc.returncode, 0, proc.stderr)
        self.assertIn(
            "ImportError: chdb %s for x86-64 needs a CPU with AVX2 (x86-64-v3)" % chdb.__version__,
            proc.stderr)


if __name__ == "__main__":
    unittest.main()
