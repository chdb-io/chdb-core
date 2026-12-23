#!/usr/bin/env python3
"""Check libchdb.dll and its import libraries, as chdb/build_windows_on_linux.sh leaves them.

Usage: check_windows_library.py <dir with libchdb.dll, libchdb.dll.a and chdb.lib>

- libchdb.dll exports exactly the C API, and imports only DLLs that ship with Windows 10. In
  particular no Python, no msvcrt.dll and no MinGW runtime DLL.
- Both import libraries have every function of the C API, and name libchdb.dll as the DLL to load.
"""

import re
import sys
from pathlib import Path

from check_export_contract import check_contract
from check_windows_module import exports, imports, is_system, run


def main():
    root = Path(sys.argv[1])
    errors = []
    contract = check_contract()  # chdb/libchdb_export.def, which agrees with the lists for Linux and macOS

    dll = root / "libchdb.dll"
    dll_exports = exports(dll)
    for name in sorted(contract - dll_exports):
        errors.append(f"{dll.name} does not export {name}")
    for name in sorted(dll_exports - contract):
        errors.append(f"{dll.name} exports {name}, which is not in the C API")
    for name in imports(dll):
        if not is_system(name):
            errors.append(f"{dll.name} imports {name}")

    for lib in (root / "libchdb.dll.a", root / "chdb.lib"):
        symbols = set(re.findall(r"\b__imp_(\w+)$", run("llvm-nm-21", str(lib)), re.MULTILINE))
        for name in sorted(contract - symbols):
            errors.append(f"{lib.name} has no {name}")
        if b"libchdb.dll" not in lib.read_bytes():
            errors.append(f"{lib.name} does not name libchdb.dll")

    if errors:
        print("libchdb.dll check FAILED:")
        for e in errors:
            print("  " + e)
        sys.exit(1)
    print(f"libchdb.dll check passed ({len(contract)} functions, both import libraries)")


if __name__ == "__main__":
    main()
