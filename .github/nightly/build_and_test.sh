#!/usr/bin/env bash
# Check out the submodules, build chdb-core, run the durable-ABI test and the Python
# tests on Python 3.14, then build chdb-core-lite and run its tests, as the Linux
# x86_64 wheel workflow does, so the daily sync can check itself before it opens a
# pull request; chdb/build.sh itself builds with Python 3.9, as it requires. Run it
# from anywhere in the checkout: the first run builds everything, later runs rebuild
# what changed. Each step's full log goes to .sync/build/; a failing step prints the
# end of its log. The last line is PASS or FAIL, and .sync/build.json records the
# result, and the state it was for, for the pull request.

set -uo pipefail

cd "$(git rev-parse --show-toplevel)"
logs=.sync/build
mkdir -p "$logs"

export PATH="$HOME/.pyenv/bin:$PATH"
eval "$(pyenv init -)"
pyenv shell 3.9
if [ -f "$HOME/.cargo/env" ]; then
  . "$HOME/.cargo/env"
fi
export CC=/usr/bin/clang CXX=/usr/bin/clang++
# chDB's AI client picks these up, and the Claude Code step has ANTHROPIC_API_KEY:
# the AI tests would then call a provider and fail instead of skipping, as in CI.
unset ANTHROPIC_API_KEY OPENAI_API_KEY AI_API_KEY
# The pybind11 shims for the two installed versions only; the default wants all seven.
export CHDB_PYBIND11_PYTHON_VERSIONS="3.9 3.14"
# vars.sh writes CHDB_VERSION into chdb.h; hand it the value the sync left there,
# or the build would rewrite the header.
CHDB_VERSION=$(sed -n 's/^#define CHDB_VERSION "\(.*\)"$/\1/p' programs/local/chdb.h)
export CHDB_VERSION

lite=false  # whether chdb-core-lite passed too

record() {  # record pass|fail [step]
  python3 - "$1" "${2:-}" "$lite" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path

result, step = sys.argv[1], sys.argv[2]
# The same hash daily_sync.py stage takes, to tell whether the sync changed later.
diff = subprocess.run(["git", "diff", "HEAD", "--binary", "--ignore-submodules=dirty"],
                      capture_output=True, check=True).stdout
tail = ""
if step:
    tail = "\n".join(Path(f".sync/build/{step}.log").read_text(errors="replace").splitlines()[-60:])
record = {"result": result, "step": step, "lite": sys.argv[3] == "true",
          "tree": hashlib.sha256(diff).hexdigest(), "tail": tail}
Path(".sync/build.json").write_text(json.dumps(record, indent=2) + "\n")
PY
}

step() {  # step NAME COMMAND...
  local name=$1
  shift
  echo "== $name"
  if ! "$@" > "$logs/$name.log" 2>&1; then
    echo "-- $name failed; the end of $logs/$name.log:"
    tail -n 150 "$logs/$name.log"
    record fail "$name"
    echo "FAIL: $name"
    exit 1
  fi
}

# The two packages ship the same chdb/, so only one of them at a time.
install_wheel() {
  python -m pip uninstall -y chdb-core chdb-core-lite &&
    python -m pip install --force-reinstall dist/*.whl "pandas>=3.0" adbc-driver-manager==1.8.0
}

# setup.py renames the package in pyproject.toml for this wheel. The original waits in
# .sync/ meanwhile: a run stopped halfway is put right by the next one, or by
# daily_sync.py stage.
lite_wheel() {
  cp pyproject.toml .sync/pyproject.toml
  CHDB_LITE=1 make wheel
  local status=$?
  mv .sync/pyproject.toml pyproject.toml
  return $status
}
if [ -f .sync/pyproject.toml ]; then
  mv .sync/pyproject.toml pyproject.toml
fi

# Submodules at the pins the index records, so a bump the sync made, or a conflict
# left in .gitmodules, shows up here rather than as a confusing build error.
step submodules .github/scripts/update-submodules.sh
step build bash ./chdb/build.sh
step smoke bash ./chdb/test_smoke.sh
step abi bash ./examples/runDurableAbiTest.sh
rm -rf dist
step wheel make wheel
pyenv shell 3.14
step install install_wheel
step test make test
# Recorded before chdb-core-lite, in case the deadline stops that part.
record pass

# chdb-core-lite, in its own build directory: both builds stay incremental.
pyenv shell 3.9
step lite-build env CHDB_LITE=1 CHDB_BUILD_DIR="$PWD/buildlib-lite" bash ./chdb/build.sh
rm -rf dist
step lite-wheel lite_wheel
pyenv shell 3.14
step lite-install install_wheel
step lite-test env CHDB_LITE=1 make test
lite=true
record pass
echo "PASS"
