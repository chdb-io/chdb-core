---
name: resolve-sync-conflicts
description: Finish the daily ClickHouse master sync in chdb-core once the upstream diff is applied (.github/nightly/daily_sync.py apply) - resolve its conflicts, build, run the Python tests, fix what the sync broke, and write the notes for the pull request. Use in the daily-sync workflow, or when a person finishes a sync by hand.
---

# Finish a daily sync

The daily sync applies the ClickHouse master diff `UPSTREAM_COMMIT..target` to the
paths chDB keeps. Files where that diff and chDB's own changes touch the same lines
are left with conflict markers (zdiff3 style: ours, base, theirs). "Ours" is chDB
main; "theirs" is upstream; the base section is the upstream file before the diff.
The job is to get from there to a sync that builds and passes the Python tests.

## Finding what you need

As in a monthly upgrade, look it up with Git:

- The range: `git show HEAD:UPSTREAM_COMMIT` is the ClickHouse commit `main` was
  synced to (`base`); `UPSTREAM_COMMIT` in the work tree is the one this sync goes
  to (`target`).
- The conflicts: `git diff --name-only --diff-filter=U` and `git status --short`.
- Upstream: the ClickHouse repository the sync fetched stands in for the release
  tags a monthly upgrade has in its own. For example
  `git --git-dir="$SYNC_WORK/clickhouse.git" show <base>:<path>`, the same with
  `<target>`, `diff <base> <target> -- <path>` and `log <base>..<target> -- <path>`.
  It holds the history; contents it lacks are fetched from GitHub when asked for.
- What syncs have broken before:
  `.agents/skills/sync-clickhouse-baseline/references/guide.md`, kept for the
  person-led upgrade. Its import rules, risky modules, the embedded, client and
  host-lifecycle reviews, the failure patterns, the test attribution notes, the five
  audits and the validation order apply here as they are, as far as one Linux
  x86_64 machine reaches; the pull request's CI covers the rest. Its review
  documents, approval stops and commit layout do not: here nobody waits for
  approval, and the workflow commits.
- The Windows port: chDB builds more for Windows than upstream does. What a sync keeps
  and adapts for it is in
  `.agents/skills/sync-clickhouse-baseline/references/windows-port.md`.

## Procedure

1. Read the guide above, then resolve every conflict, following the rules below,
   and write `.sync/resolution.md` (see Output). Bring it up to date after each step
   below: the daily workflow stops Claude Code at 05:00 UTC, and the pull request
   opens with what the file says then.
2. Run the checks that cost seconds, and fix what they report that is real:
   - `python3 .github/nightly/checks.py all` scripts the guide's cheapest audits:
     chDB lines a merge dropped and upstream lines that never arrived,
     `ForceFunctionReferences.cpp` against `REGISTER_FUNCTION` both ways,
     `LocalServer` initialisation `EmbeddedServer` lacks, and submodule bumps
     against their `contrib/*-cmake` file lists. The pull request shows its last
     report.
   - `.github/scripts/check-abi-version.sh` and
     `python3 chdb/build/check_export_contract.py`, the first cheap checks of the
     guide's validation order: the C API's version line and its export lists.
3. Run `bash .github/nightly/build_and_test.sh`. It builds chDB, runs the durable-ABI
   test and the Python tests, then builds chdb-core-lite and runs its tests; the steps
   named `lite-*` are chdb-core-lite's. The first run builds everything (about an hour
   and a half); later runs rebuild what changed. To check one file quickly, build its
   object with `ninja -C buildlib <target>`, or `-C buildlib-lite` for chdb-core-lite.
4. If it fails, find the cause in its output and the full logs in `.sync/build/`,
   fix what the sync broke, and run it again. Repeat until it prints PASS, or until
   you can make no further progress. On a crash, get a stack from a debugger before
   changing code.
5. Finish `.sync/resolution.md`.

## Rules

1. **Resolve by intent, hunk by hunk.** Read what each side changed and why. Take
   upstream where the chDB side is only text left over from an older sync; keep a
   real chDB feature or fix, adapted to the new upstream API; keep both when the
   changes are independent; decide words or arguments separately when one line
   carries several changes. Never take a whole side for a file.
2. **chDB changes must survive.** Code under `CHDB_LITE`, `CHDB_WASM_*`, `OS_WASM`,
   `USE_PYTHON` or another `CHDB*` guard, lines marked `// chdb:`, and embedded-server
   hooks stay, and so do chDB's Windows changes. Upstream decides everything else.
3. **When upstream removed or rewrote code a chDB change depends on**, do not
   resurrect the removed upstream code. Adapt the chDB change to the new upstream
   design when the adaptation is clear. Otherwise take the upstream version, add
   `// chdb: TODO(sync) <what is lost>` at the spot, and say so in the notes.
4. **Modify/delete** (upstream deleted a file chDB changed; `git status` shows `UD`
   and the work tree holds chDB's version): keep it deleted (`git rm`) unless chDB
   code still includes or calls it; explain the choice.
5. **Fix build and test failures where chDB meets upstream**: in chDB's own files
   (those upstream does not have, such as `programs/local/EmbeddedServer.cpp`) or in
   the conflicted files. Change another upstream file only when there is no other
   way, and say why in the notes. Leave `.github/`, `UPSTREAM_COMMIT` and the
   version files alone.
6. **Never weaken or remove a test** to get a pass. Change an expectation only when
   the new upstream behavior is intended, and say so in the notes.
7. **Stage a file you create** with `git add <path>`, or it is left out. Do not
   commit or push.
8. **No conflict markers may remain**: `<<<<<<<`, `|||||||`, `=======`, `>>>>>>>`.
9. **Resolve `.gitmodules` first** when it conflicts, and `git add` it only once it is
   clean: Git 2.55 and later refuse most commands that touch a submodule (`git status`,
   `git diff`, `git add`, the submodule checkout) while a staged `.gitmodules` has
   markers in it.

## Output

Write `.sync/resolution.md`; it becomes the pull request's "What the AI did":

- each conflicted file: what chDB changed, what upstream changed (with the pull
  request numbers), and how the two were combined;
- what you changed to make the build and the tests pass, and why;
- whether the last `build_and_test.sh` run passed; if not, what still fails and what
  you tried;
- a "Needs a person" list: anything left as `TODO(sync)` or that you are unsure about.
  Leave it out only if there is nothing.

Keep it short; the reviewer reads the diff next to it.
