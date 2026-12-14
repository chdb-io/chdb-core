#!/usr/bin/env python3
"""import chdb raises ImportError on a Python the module has no helper library for.

The stable-ABI module (_chdb.abi3.so, or _chdb.pyd on Windows) loads a helper
library built for each Python X.Y, and its loader ends the process when the file
is missing. A Python released after the wheel was built has none, so chdb checks
for the file before it imports the module.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import chdb

PACKAGE_DIR = os.path.dirname(os.path.abspath(chdb.__file__))
VERSION = "%d.%d" % sys.version_info[:2]
HELPER = chdb._HELPER_PREFIX + VERSION + chdb._HELPER_SUFFIX


def _is_binary(directory, name):
    return os.path.isfile(os.path.join(directory, name)) and not name.endswith((".py", ".pyi"))


@unittest.skipUnless(os.path.exists(os.path.join(PACKAGE_DIR, HELPER)), "no per-version helper libraries in this build")
class TestUnsupportedPythonVersion(unittest.TestCase):
    def test_import_raises_import_error(self):
        with tempfile.TemporaryDirectory() as root:
            # The package's Python files, and empty stand-ins for its binaries other than this
            # Python's helper library: the check runs before anything is loaded.
            package = os.path.join(root, "chdb")
            shutil.copytree(
                PACKAGE_DIR, package, ignore=lambda directory, names: [n for n in names if _is_binary(directory, n)]
            )
            for name in os.listdir(PACKAGE_DIR):
                if _is_binary(PACKAGE_DIR, name) and name != HELPER:
                    open(os.path.join(package, name), "wb").close()
            proc = subprocess.run(
                [sys.executable, "-c", "import chdb"],
                cwd=root,
                env=dict(os.environ, PYTHONPATH=root),
                capture_output=True,
                text=True,
                timeout=300,
            )
        self.assertNotEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("ImportError: chdb", proc.stderr)
        self.assertIn("does not support Python %s: %s is not in" % (VERSION, HELPER), proc.stderr)


if __name__ == "__main__":
    unittest.main()
