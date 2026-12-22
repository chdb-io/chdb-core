#!/usr/bin/env python3
"""Gate 3a: the three checked-in export allow-lists must describe the same C API contract.

`chdb/libchdb_export.map` (Linux version script), `chdb/libchdb_export_macos.txt` (macOS
-exported_symbols_list) and `chdb/libchdb_export.def` (Windows module definition) are maintained
by hand and drift apart easily. They are the only checked-in statement of what the public C ABI
is, so everything downstream - including the static-library reachability gate - reads the contract
from here rather than hard-coding a symbol count.

Prints the contract, one unprefixed symbol per line, to stdout. Diagnostics go to stderr,
so `check_export_contract.py > contract.txt` is safe.
"""

import argparse
import os
import re
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_MAP = os.path.join(REPO_ROOT, "chdb", "libchdb_export.map")
DEFAULT_MACOS = os.path.join(REPO_ROOT, "chdb", "libchdb_export_macos.txt")
DEFAULT_DEF = os.path.join(REPO_ROOT, "chdb", "libchdb_export.def")


def parse_version_script(path):
    """Symbols listed in the `global:` section of a linker version script."""
    text = re.sub(r"/\*.*?\*/", "", open(path).read(), flags=re.DOTALL)
    match = re.search(r"\bglobal:(.*?)\blocal:", text, flags=re.DOTALL)
    if not match:
        raise SystemExit(f"{path}: no 'global: ... local:' section found")
    return set(re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*;", match.group(1)))


def parse_exported_symbols_list(path):
    """Symbols in a Mach-O -exported_symbols_list, with the leading underscore removed."""
    symbols = set()
    for lineno, line in enumerate(open(path), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        if not line.startswith("_"):
            raise SystemExit(f"{path}:{lineno}: Mach-O symbol must start with '_': {line}")
        symbols.add(line[1:])
    return symbols


def parse_def(path):
    """Symbols in the EXPORTS section of a Windows module-definition file."""
    text = "\n".join(line.split(";", 1)[0] for line in open(path))
    match = re.search(r"^EXPORTS\s*$(.*)", text, flags=re.DOTALL | re.MULTILINE)
    if not match:
        raise SystemExit(f"{path}: no EXPORTS section found")
    return set(match.group(1).split())


def check_contract(map_path=DEFAULT_MAP, macos_path=DEFAULT_MACOS, def_path=DEFAULT_DEF):
    """The C API contract, or SystemExit when the lists disagree."""
    lists = [
        (map_path, parse_version_script(map_path)),
        (macos_path, parse_exported_symbols_list(macos_path)),
        (def_path, parse_def(def_path)),
    ]
    contract = set.union(*(symbols for _, symbols in lists))
    missing = [(path, sorted(contract - symbols)) for path, symbols in lists if symbols != contract]
    for path, symbols in missing:
        for symbol in symbols:
            print(f"  not in {path}: {symbol}", file=sys.stderr)
    if missing:
        raise SystemExit(
            "Export allow-lists disagree. Every public chdb_* symbol declared CHDB_EXPORT in\n"
            "programs/local/chdb.h must be listed in all three files.")
    return contract


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--map", default=DEFAULT_MAP)
    parser.add_argument("--macos", default=DEFAULT_MACOS)
    parser.add_argument("--def", dest="def_path", default=DEFAULT_DEF)
    args = parser.parse_args()

    contract = check_contract(args.map, args.macos, args.def_path)
    print(f"C API contract: {len(contract)} symbols, the allow-lists agree", file=sys.stderr)
    for symbol in sorted(contract):
        print(symbol)


if __name__ == "__main__":
    main()
