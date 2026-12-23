#!/usr/bin/env python3
"""Offline tests for the daily-sync and nightly tooling. Run by Pull-CI."""

from __future__ import annotations

import collections
import gzip
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
import types
import unittest
import unittest.mock
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


sync = load("daily_sync", HERE / "daily_sync.py")
checks = load("checks", HERE / "checks.py")
publish = load("publish", HERE / "publish.py")
report = load("report", HERE / "report.py")
nightly_data = load("nightly_data", HERE / "nightly_data.py")
chdb_nightly = load("chdb_nightly", HERE / "chdb_nightly.py")
# The API imports boto3 and chDB, which these offline tests need not install.
with unittest.mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: unittest.mock.MagicMock())}):
    api = load("app", HERE / "api" / "app.py")
preflight = load("sync_preflight", sync.PREFLIGHT)

ZERO = "0" * 40
A = "a" * 40
B = "b" * 40


class ParseAndClassify(unittest.TestCase):
    def raw(self, *records):
        return "".join(f":{om} {nm} {os_} {ns} {st}\0{path}\0" for om, nm, os_, ns, st, path in records)

    def test_parse_raw(self):
        raw = self.raw(("100644", "100644", A, B, "M", "src/a.cpp"), ("000000", "160000", ZERO, B, "A", "contrib/x"))
        changes = sync.parse_raw(raw)
        self.assertEqual([c.path for c in changes], ["src/a.cpp", "contrib/x"])
        self.assertEqual(changes[1].new_mode, "160000")

    def test_classify(self):
        chdb = {"src/kept.cpp", "ci/stale.py", "utils/changelog/changelog.py", "utils/list-licenses/list-licenses.sh",
                "README.md", "src/gone.cpp"}
        raw = self.raw(
            ("100644", "100644", A, B, "M", "src/kept.cpp"),
            ("100644", "100644", A, B, "M", "src/dropped.cpp"),
            ("100644", "100644", A, B, "M", "ci/stale.py"),
            ("100644", "100644", A, B, "M", "utils/changelog/changelog.py"),
            ("100644", "100644", A, B, "M", "utils/list-licenses/list-licenses.sh"),
            ("000000", "100644", ZERO, B, "A", "utils/list-licenses/Unlicense.txt"),
            ("100644", "100644", A, B, "M", "README.md"),
            ("000000", "100644", ZERO, B, "A", "src/new.cpp"),
            ("000000", "100644", ZERO, B, "A", "tests/queries/0_x.sql"),
            ("000000", "100644", ZERO, B, "A", "utils/new-tool/main.cpp"),
            ("100644", "000000", A, ZERO, "D", "src/gone.cpp"),
            ("160000", "160000", A, B, "M", "contrib/lib"),
        )
        files, gitlinks, skipped = sync.classify(sync.parse_raw(raw), chdb, preflight)
        self.assertEqual(files, ["src/kept.cpp", "utils/list-licenses/list-licenses.sh", "utils/list-licenses/Unlicense.txt",
                                 "src/new.cpp", "src/gone.cpp"])
        self.assertEqual([g.path for g in gitlinks], ["contrib/lib"])
        self.assertEqual(skipped["chDB keeps its own version"], 1)
        self.assertEqual(skipped["changed in a tree chDB drops"], 2)

    def test_parse_tags(self):
        out = (f"{A}\trefs/tags/v26.10.1.1-new\n{B}\trefs/tags/v26.10.1.1-new^{{}}\n"
               f"{ZERO}\trefs/tags/v26.11.1.1-new\n")
        self.assertEqual(sync.parse_tags(out), {"v26.10.1.1-new": B, "v26.11.1.1-new": ZERO})

    def test_line_of(self):
        self.assertEqual(sync.line_of("v27.1.1.1-new"), "26.12")
        self.assertEqual(sync.line_of("v26.12.1.1-new"), "26.11")
        self.assertEqual(sync.line_of("v26.4.1.1-new"), "26.3")

    def test_conflict_marker(self):
        self.assertTrue(sync.CONFLICT_MARKER.search("a\n<<<<<<< ours\nb\n"))
        self.assertTrue(sync.CONFLICT_MARKER.search("a\n|||||||\n"))
        self.assertFalse(sync.CONFLICT_MARKER.search("a <<<<<<< b\n"))


class BranchPoints(unittest.TestCase):
    def test_sync_stops_at_the_next_branch_point(self):
        with tempfile.TemporaryDirectory() as tmp:
            up, work = Path(tmp, "up"), Path(tmp, "work")
            up.mkdir()
            work.mkdir()

            def git(*args, cwd=up):
                ident = ["-c", "user.name=t", "-c", "user.email=t@t"]
                done = subprocess.run(["git", *ident, *args], cwd=cwd, check=True, capture_output=True, text=True)
                return done.stdout.strip()

            def commit(message):
                git("commit", "-q", "--allow-empty", "-m", message)
                return git("rev-parse", "HEAD")

            git("init", "-q", "-b", "master")
            git("config", "uploadpack.allowAnySHA1InWant", "true")
            commit("26.9 branch point")
            git("tag", "-a", "-m", "branch point", "v26.10.1.1-new")
            git("checkout", "-q", "-b", "26.9")
            release = commit("v26.9.2.8-stable")
            git("checkout", "-q", "master")
            before = commit("26.10 work")
            point = commit("26.10 branch point")
            git("tag", "-a", "-m", "branch point", "v26.11.1.1-new")
            after = commit("26.11 work")

            bare = sync.upstream_dir(work)
            git("init", "-q", "--bare", str(bare), cwd=work)
            git(f"--git-dir={bare}", "remote", "add", "origin", up.as_uri(), cwd=work)
            git(f"--git-dir={bare}", "fetch", "-q", "--no-tags", "--shallow-exclude=v26.10.1.1-new", "origin",
                f"+refs/heads/master:{sync.UPSTREAM_MASTER}", release, cwd=work)
            # fetch's branch_point_before leaves the tags no older than the release here.
            for tag in ("v26.10.1.1-new", "v26.11.1.1-new"):
                git(f"--git-dir={bare}", "fetch", "-q", "--no-tags", "--depth=1", "origin",
                    f"+refs/tags/{tag}:refs/upstream-tags/{tag}", cwd=work)

            stop = ("v26.11.1.1-new", point)
            self.assertEqual(sync.next_branch_point(work, release, after), stop)
            self.assertEqual(sync.next_branch_point(work, before, after), stop)
            self.assertIsNone(sync.next_branch_point(work, point, after))
            self.assertIsNone(sync.next_branch_point(work, release, before))


class ShallowStop(unittest.TestCase):
    def test_branch_point_before_follows_the_version_line(self):
        """The history fetch stops where the base's line began, even for a release made after the next branch point."""
        with tempfile.TemporaryDirectory() as tmp:
            up, work = Path(tmp, "up"), Path(tmp, "work")
            up.mkdir()
            work.mkdir()

            def git(*args, cwd=up):
                ident = ["-c", "user.name=t", "-c", "user.email=t@t"]
                return subprocess.run(["git", *ident, *args], cwd=cwd, check=True, capture_output=True,
                                      text=True).stdout.strip()

            def commit(message, line):
                (up / "cmake").mkdir(exist_ok=True)
                (up / "cmake/autogenerated_versions.txt").write_text(f"SET(VERSION_STRING {line}.1.1)\n")
                git("add", "-A")
                git("commit", "-q", "--allow-empty", "-m", message)
                return git("rev-parse", "HEAD")

            git("init", "-q", "-b", "master")
            git("config", "uploadpack.allowAnySHA1InWant", "true")
            git("config", "uploadpack.allowFilter", "true")
            # As upstream does it: a branch point still carries the old line; master's next commit starts the new one.
            commit("26.10 branch point", "26.10")
            git("tag", "-a", "-m", "branch point", "v26.11.1.1-new")
            commit("26.11 work", "26.11")
            point_2611 = commit("26.11 branch point", "26.11")
            git("tag", "-a", "-m", "branch point", "v26.12.1.1-new")
            dev_2612 = commit("26.12 work", "26.12")
            point_2612 = commit("26.12 branch point", "26.12")
            git("tag", "-a", "-m", "branch point", "v27.1.1.1-new")
            dev_271 = commit("27.1 work", "27.1")
            git("checkout", "-q", "-b", "26.11", point_2611)
            release_2611 = commit("v26.11.5.1-stable, made after 26.12 branched off", "26.11")
            git("checkout", "-q", "master")

            bare = sync.upstream_dir(work)
            git("init", "-q", "--bare", str(bare), cwd=work)
            git(f"--git-dir={bare}", "remote", "add", "origin", up.as_uri(), cwd=work)
            git(f"--git-dir={bare}", "config", "remote.origin.promisor", "true", cwd=work)
            git(f"--git-dir={bare}", "fetch", "-q", "--no-tags", "origin", f"+refs/heads/master:{sync.UPSTREAM_MASTER}",
                "+refs/heads/26.11:refs/remotes/origin/26.11", cwd=work)
            for base, stop in ((release_2611, "v26.11.1.1-new"), (dev_2612, "v26.12.1.1-new"),
                               (point_2612, "v26.12.1.1-new"), (dev_271, "v27.1.1.1-new")):
                self.assertEqual(sync.branch_point_before(work, base), stop)


class ReleaseTargets(unittest.TestCase):
    """choose_target around a release, against a local upstream as fetch leaves it."""

    def git(self, *args, cwd=None):
        ident = ["-c", "user.name=t", "-c", "user.email=t@t"]
        done = subprocess.run(["git", *ident, *args], cwd=cwd or self.up, check=True, capture_output=True, text=True)
        return done.stdout.strip()

    def commit(self, message):
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.up, self.work = Path(tmp.name, "up"), Path(tmp.name, "work")
        self.up.mkdir()
        self.work.mkdir()
        self.git("init", "-q", "-b", "master")
        self.git("config", "uploadpack.allowAnySHA1InWant", "true")
        self.before = self.commit("26.12 work")
        self.point = self.commit("26.12 branch point")
        self.git("tag", "-a", "-m", "branch point", "v27.1.1.1-new")
        self.after = self.commit("27.1 work")
        self.git("checkout", "-q", "-b", "26.12", self.point)
        self.first = self.commit("Backport #1 to 26.12")
        self.second = self.commit("Backport #2 to 26.12")
        self.git("checkout", "-q", "master")

        bare = sync.upstream_dir(self.work)
        self.git("init", "-q", "--bare", str(bare), cwd=self.work)
        self.git(f"--git-dir={bare}", "remote", "add", "origin", self.up.as_uri(), cwd=self.work)
        self.git(f"--git-dir={bare}", "fetch", "-q", "--no-tags", "origin", f"+refs/heads/master:{sync.UPSTREAM_MASTER}",
                 "+refs/heads/26.12:refs/remotes/origin/26.12", cwd=self.work)
        # fetch's branch_point_before leaves the branch point's tag here.
        self.git(f"--git-dir={bare}", "fetch", "-q", "--no-tags", "--depth=1", "origin",
                 "+refs/tags/v27.1.1.1-new:refs/upstream-tags/v27.1.1.1-new", cwd=self.work)
        self.green = lambda: (self.after, "newest master commit that passed MasterCI")

    def choose(self, base, days=0, closed=set):
        now = time.time() + days * 86400
        with unittest.mock.patch.object(sync.time, "time", return_value=now):
            return sync.choose_target(self.work, base, self.green, closed)

    def test_before_the_release(self):
        target, reason, tag = self.choose(self.before)
        self.assertEqual((target, tag), (self.point, "v27.1.1.1-new"))  # stops at the branch point
        self.assertIn("waits there for the first stable release of 26.12", reason)
        target, reason, tag = self.choose(self.point)
        self.assertEqual((target, tag), (self.point, ""))  # waits: nothing to do
        self.assertIn("waiting at the branch point tagged v27.1.1.1-new", reason)
        self.assertEqual(self.choose(self.point, days=60)[0], self.point)  # and keeps waiting, however long

    def test_after_the_release(self):
        self.git("tag", "v26.12.1.5-stable", self.first)
        self.git("tag", "-a", "-m", "release", "v26.12.2.3-stable", self.second)
        self.git("tag", "v26.12.9.1-testing", self.after)  # not a release
        expected = (self.second, "the newest stable release of 26.12, v26.12.2.3-stable", "v26.12.2.3-stable")
        self.assertEqual(self.choose(self.before), expected)  # straight past the branch point to the release
        self.assertEqual(self.choose(self.point), expected)
        self.assertEqual(self.choose(self.second), (*self.green(), ""))  # from the release, back to master

    def test_declined_release(self):
        """A line whose sync to its release was closed without merging is skipped: back to master."""
        self.git("tag", "v26.12.1.5-stable", self.first)
        declined = lambda: {"26.12"}  # noqa: E731
        target, reason, tag = self.choose(self.point, closed=declined)
        self.assertEqual((target, tag), (self.after, ""))  # from the branch point, on with master
        self.assertIn("26.12's stable release was closed without merging", reason)
        self.assertEqual(self.choose(self.before, closed=declined), (*self.green(), ""))  # doesn't stop on the way
        self.assertEqual(self.choose(self.point, closed=lambda: {"26.11"})[2], "v26.12.1.5-stable")  # another line

    def test_skipped_lines(self):
        prs = [
            {"title": "Sync ClickHouse up to v26.12.1.5-stable [26.12 release]", "mergedAt": None,
             "headRepositoryOwner": {"login": "chdb-io"}},
            {"title": "Sync ClickHouse up to v26.11.3.1-stable [26.11 release]", "mergedAt": "2026-11-30T00:00:00Z",
             "headRepositoryOwner": {"login": "chdb-io"}},  # merged: not declined
            {"title": "Sync ClickHouse up to v26.10.2.1-stable [26.10 release]", "mergedAt": None,
             "headRepositoryOwner": {"login": "someone"}},  # not this repository's sync branch
            {"title": "Sync ClickHouse master up to fd8a560aefc [26.12 branch point]", "mergedAt": None,
             "headRepositoryOwner": {"login": "chdb-io"}},  # a branch point, not a release
        ]
        self.assertEqual(sync.skipped_lines(prs, "chdb-io"), {"26.12"})


def git_in(cwd: Path, *args, stdin=None) -> str:
    ident = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "init.defaultBranch=master"]
    return subprocess.run(["git", *ident, *args], cwd=cwd, input=stdin, check=True,
                          capture_output=True, text=True).stdout.strip()


class ApplyAndStage(unittest.TestCase):
    """The scripts on a copy of their own, against a blobless clone, as the workflow runs them."""

    def test_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            up, chdb, work = tmp / "up", tmp / "chdb", tmp / "work"

            def write(root, files):
                for path, text in files.items():
                    (root / path).parent.mkdir(parents=True, exist_ok=True)
                    (root / path).write_text(text)

            versions = "cmake/autogenerated_versions.txt"
            # A submodule the sync bumps while the work tree still has the old commit
            # checked out, and a .gitmodules both sides extend at the same place.
            lib = tmp / "lib"
            lib.mkdir()
            git_in(lib, "init", "-q")
            git_in(lib, "commit", "-q", "--allow-empty", "-m", "one")
            pin_old = git_in(lib, "rev-parse", "HEAD")
            git_in(lib, "commit", "-q", "--allow-empty", "-m", "two")
            pin_new = git_in(lib, "rev-parse", "HEAD")
            module = '[submodule "contrib/{0}"]\n\tpath = contrib/{0}\n\turl = https://example.com/{0}.git\n'.format
            up.mkdir()
            git_in(up, "init", "-q")
            git_in(up, "config", "uploadpack.allowFilter", "true")
            git_in(up, "config", "uploadpack.allowAnySHA1InWant", "true")
            write(up, {"src/both.cpp": "int x = 1;\n", "src/gone.cpp": "int g;\n", "src/plain.cpp": "int p;\n",
                       versions: "SET(VERSION_STRING 26.9.1.1)\n", ".gitmodules": module("lib")})
            git_in(up, "add", "-A")
            git_in(up, "update-index", "--add", "--cacheinfo", f"160000,{pin_old},contrib/lib")
            git_in(up, "commit", "-qm", "base")
            base = git_in(up, "rev-parse", "HEAD")
            write(up, {"src/both.cpp": "int x = 2;\n", "src/new.cpp": "int n;\n", ".gitmodules": module("lib") + module("up")})
            git_in(up, "rm", "-q", "src/gone.cpp", "src/plain.cpp")
            git_in(up, "add", "-A")
            git_in(up, "update-index", "--add", "--cacheinfo", f"160000,{pin_new},contrib/lib")
            git_in(up, "commit", "-qm", "Merge pull request #7 from a/b")
            target = git_in(up, "rev-parse", "HEAD")

            chdb.mkdir()
            git_in(chdb, "init", "-q")
            for script in (HERE / "daily_sync.py", sync.PREFLIGHT):
                rel = script.relative_to(ROOT)
                (chdb / rel).parent.mkdir(parents=True, exist_ok=True)
                (chdb / rel).write_text(script.read_text())
            write(chdb, {"src/both.cpp": "int x = 1; // chdb\n", "src/gone.cpp": "int g; // chdb\n",
                         "src/plain.cpp": "int p;\n", versions: "SET(VERSION_STRING 26.9.1.1)\n",
                         "programs/local/chdb.h": '#define CHDB_VERSION "26.9.0"\n', "UPSTREAM_COMMIT": base + "\n",
                         ".gitmodules": module("lib") + module("ours")})
            git_in(tmp, "clone", "-q", str(lib), str(chdb / "contrib/lib"))
            git_in(chdb / "contrib/lib", "checkout", "-q", pin_old)
            git_in(chdb, "-c", "advice.addEmbeddedRepo=false", "add", "-A")
            git_in(chdb, "commit", "-qm", "chdb")
            start = git_in(chdb, "rev-parse", "HEAD")

            bare = sync.upstream_dir(work)
            git_in(tmp, "init", "-q", "--bare", str(bare))
            git_in(tmp, f"--git-dir={bare}", "remote", "add", "origin", up.as_uri())
            git_in(tmp, f"--git-dir={bare}", "config", "remote.origin.promisor", "true")
            git_in(tmp, f"--git-dir={bare}", "config", "remote.origin.partialclonefilter", "blob:none")
            git_in(tmp, f"--git-dir={bare}", "fetch", "-q", "--filter=blob:none", "origin",
                   f"+refs/heads/master:{sync.UPSTREAM_MASTER}")

            script = ["python3", ".github/nightly/daily_sync.py"]
            subprocess.run([*script, "apply", "--work", str(work), "--target", target], cwd=chdb, check=True,
                           capture_output=True)
            status = git_in(chdb, "status", "--porcelain", "--untracked-files=no")
            self.assertIn("UU src/both.cpp", status)
            self.assertIn("UD src/gone.cpp", status)  # deleted upstream after chDB changed it
            self.assertIn("D  src/plain.cpp", status)
            self.assertIn("UU .gitmodules", status)
            self.assertEqual(git_in(chdb, "show", ":1:src/gone.cpp"), "int g;")  # upstream's base, copied here
            self.assertFalse(Path(git_in(chdb, "rev-parse", "--git-path", "objects/info/alternates")).exists())
            subprocess.run([*script, "snapshot"], cwd=chdb, check=True, capture_output=True)
            self.assertIn("UD src/gone.cpp", git_in(chdb, "status", "--porcelain", "--untracked-files=no"))

            write(chdb, {"src/both.cpp": "int x = 2; // chdb\n", "src/fix.cpp": "int f;\n",
                         ".gitmodules": module("lib") + module("ours") + module("up")})
            git_in(chdb, "add", "src/both.cpp", "src/fix.cpp", ".gitmodules")
            git_in(chdb, "rm", "-q", "src/gone.cpp")
            subprocess.run([*script, "stage"], cwd=chdb, check=True, capture_output=True)
            final = git_in(chdb, "write-tree")
            state = chdb / ".sync"
            summary = sync.json.loads((state / "summary.json").read_text())
            self.assertEqual(summary["chdb_base"], start)
            self.assertIn({"path": "src/gone.cpp", "note": "deleted upstream"}, summary["conflicts"])

            # What open_pr.sh does in the publish job: both patches on the commit the sync started from.
            pub = tmp / "pub"
            git_in(tmp, "clone", "-q", str(chdb), str(pub))
            git_in(pub, "checkout", "-q", "--detach", start)
            for patch, message in (("pr-upstream.diff", "commit-upstream.txt"), ("pr-changes.diff", "commit-changes.txt")):
                git_in(pub, "apply", "--index", "--binary", str(state / patch))
                git_in(pub, "commit", "-q", "-F", str(state / message))
            self.assertEqual(git_in(pub, "rev-parse", "HEAD~1^{tree}"), summary["apply_tree"])
            self.assertEqual(git_in(pub, "rev-parse", "HEAD^{tree}"), final)
            self.assertEqual(git_in(pub, "log", "-1", "--format=%s", "HEAD~1"), f"Sync ClickHouse master up to {target[:11]}")
            self.assertIn("<<<<<<<", git_in(pub, "show", "HEAD~1:.gitmodules"))  # the first commit, as applied
            self.assertEqual(git_in(pub, "rev-parse", "HEAD:contrib/lib"), pin_new)  # bumped, not the checkout


class FollowUpstreamLine(unittest.TestCase):
    def follow(self, upstream: str) -> tuple[dict | None, str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            versions, header = root / "versions.txt", root / "chdb.h"
            versions.write_text(f"SET(VERSION_STRING {upstream})\n")
            header.write_text('#define CHDB_VERSION "26.12.1"\n#define CHDB_VERSION_NUMBER 261201\n')
            with unittest.mock.patch.multiple(sync, ROOT=root, VERSIONS=versions, CHDB_HEADER=header,
                                              git=unittest.mock.DEFAULT):
                return sync.follow_upstream_line(), header.read_text()

    def test_new_line_moves_both_macros(self):
        result, header = self.follow("27.1.1.1")
        self.assertEqual(result, {"from": "26.12.1", "to": "27.1.0-dev"})
        self.assertEqual(header, '#define CHDB_VERSION "27.1.0-dev"\n#define CHDB_VERSION_NUMBER 270100\n')

    def test_same_line_keeps_them(self):
        result, header = self.follow("26.12.3.4")
        self.assertIsNone(result)
        self.assertEqual(header, '#define CHDB_VERSION "26.12.1"\n#define CHDB_VERSION_NUMBER 261201\n')


class Messages(unittest.TestCase):
    summary = {
        "base": A, "target": B, "target_reason": "newest master commit that passed MasterCI",
        "upstream_prs": [1, 2, 3], "applied_files": ["src/a.cpp"], "skipped": {"x": 4},
        "conflicts": [{"path": "src/a.cpp"}],
        "changed_files": ["src/a.cpp", "programs/local/EmbeddedServer.cpp"],
        "extra_files": ["programs/local/EmbeddedServer.cpp"], "markers_left": [], "changed_by": "Claude Code",
        "build": {"result": "fail", "step": "test", "tail": "FAILED test_x", "current": False},
        "submodules": [{"path": "contrib/lib", "action": "bumped", "upstream_old": A, "upstream_new": B}],
        "chdb_version": {"from": "26.9.0", "to": "26.10.0-dev"},
    }

    def test_commit_message(self):
        message = sync.commit_message(self.summary)
        self.assertTrue(message.startswith("Sync ClickHouse master up to bbbbbbbbbbb\n\n"))
        self.assertIn("3 merged pull requests", message)
        self.assertIn("Submodules: 1 bumped.", message)
        self.assertIn("26.10.0-dev", message)

    def test_two_commits(self):
        self.assertIn("left with their markers", sync.commit_message(self.summary, "upstream"))
        self.assertIn("Conflicts resolved: 1.", sync.commit_message(self.summary))
        message = sync.changes_message(self.summary)
        self.assertTrue(message.startswith(
            "Resolve the sync's conflicts and fix the build and tests (Claude Code)\n\n"))
        self.assertIn("- 1 conflicted file resolved;", message)
        self.assertIn("- 1 other file changed", message)

    def test_release_title_and_body(self):
        summary = {**self.summary, "target_tag": "v26.12.1.2345-stable"}
        self.assertTrue(sync.commit_message(summary).startswith("Sync ClickHouse up to v26.12.1.2345-stable\n\n"))
        self.assertEqual(sync.pr_title(summary), "Sync ClickHouse up to v26.12.1.2345-stable [26.12 release]")
        self.assertTrue(sync.pr_body(summary).startswith(
            "Brings ClickHouse v26.12.1.2345-stable [aaaaaaaaaaa..bbbbbbbbbbb]("))

    def test_build_result(self):
        body = lambda **build: sync.pr_body({**self.summary, "build": {"step": "", "tail": "", "current": True, **build}})
        self.assertIn("**Failed at lite-build.**", body(result="fail", step="lite-build", lite=False))
        self.assertIn("chdb-core-lite passed the Python tests too.", body(result="pass", lite=True))
        self.assertIn("**The chdb-core-lite build and tests did not finish.**", body(result="pass", lite=False))

    def test_branch_point_and_master_titles(self):
        point = {**self.summary, "target_tag": "v27.1.1.1-new"}
        self.assertEqual(sync.commit_title(point), "Sync ClickHouse master up to bbbbbbbbbbb")
        self.assertEqual(sync.pr_title(point), "Sync ClickHouse master up to bbbbbbbbbbb [26.12 branch point]")
        self.assertTrue(sync.pr_body(point).startswith("Brings ClickHouse master [aaaaaaaaaaa..bbbbbbbbbbb]("))
        self.assertEqual(sync.pr_title(self.summary), "Sync ClickHouse master up to bbbbbbbbbbb")

    def test_pr_body(self):
        body = sync.pr_body(self.summary)
        self.assertIn("## Conflicts\n\n- `src/a.cpp`", body)
        self.assertIn("Target: newest master commit that passed MasterCI.", body)
        self.assertIn("**Files changed beyond the conflicts**", body)
        self.assertIn("`programs/local/EmbeddedServer.cpp`", body)
        self.assertIn("**Failed at test.**", body)
        self.assertIn("the result is for an earlier state", body)
        self.assertIn("FAILED test_x", body)
        self.assertNotIn("Conflict markers are still in", body)


class Delta(unittest.TestCase):
    up_old = "int f() {\n    return compute(1);\n}\n"
    up_new = "int f() {\n    return compute(2);\n}\n"
    chdb_old = "int f() {\n#if USE_CHDB_HOOK\n    chdb_hook();\n#endif\n    return compute(1);\n}\n"

    def test_good_merge(self):
        merged = "int f() {\n#if USE_CHDB_HOOK\n    chdb_hook();\n#endif\n    return compute(2);\n}\n"
        self.assertEqual(checks.compare_file(self.up_old, self.up_new, self.chdb_old, merged), ([], []))

    def test_chdb_change_lost(self):
        lost, missing = checks.compare_file(self.up_old, self.up_new, self.chdb_old, self.up_new)
        self.assertIn("chdb_hook();", lost)
        self.assertEqual(missing, [])

    def test_upstream_change_missing(self):
        lost, missing = checks.compare_file(self.up_old, self.up_new, self.chdb_old, self.chdb_old)
        self.assertEqual(lost, [])
        self.assertEqual(missing, ["return compute(2);"])


class Scanners(unittest.TestCase):
    def test_cmake_paths(self):
        text = (
            'set(LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/zstd/lib")\n'
            'set(SRCS "${LIBRARY_DIR}/common/zstd_common.c" "${LIBRARY_DIR}/*.c" "${LIBRARY_DIR}/${X}.c")\n'
        )
        self.assertEqual(checks.cmake_paths(text, "zstd"), ["lib/common/zstd_common.c"])

    def test_new_local_server_calls(self):
        diff = (
            "+++ b/programs/local/LocalServer.cpp\n"
            "+    registerPlanSteps();\n"
            "+    getIOThreadPool().initialize(1, 2, 3);\n"
            "+    global_context->setPageCache(x);\n"
            "-    registerOld();\n"
        )
        self.assertEqual(checks.new_local_server_calls(diff),
                         {"registerPlanSteps", "getIOThreadPool", "setPageCache"})


class Publishing(unittest.TestCase):
    linux = "chdb_core-26.10.0.dev2610151617-cp39-abi3-manylinux2014_x86_64.manylinux_2_17_x86_64.whl"
    mac = "chdb_core-26.10.0.dev2610151617-cp39-abi3-macosx_11_0_arm64.whl"
    old = "chdb_core-26.10.0.dev2609010930-cp39-abi3-manylinux2014_aarch64.manylinux_2_17_aarch64.whl"
    chdb = "chdb-4.5.0.dev2610151617-py3-none-any.whl"
    old_chdb = "chdb-4.5.0.dev2609010930-py3-none-any.whl"

    def asset(self, name, updated_at="2026-10-15T20:00:00Z"):
        return {"name": name, "size": 7, "digest": "sha256:" + "f" * 64, "updated_at": updated_at}

    def test_is_sync_merge(self):
        def pull(ref, sha, repo="chdb-io/chdb-core", merged=True):
            return {"merged_at": "2026-10-16T08:00:00Z" if merged else None, "merge_commit_sha": sha,
                    "head": {"ref": ref, "repo": {"full_name": repo} if repo else None}}
        pulls = [pull("fix/x", A), pull("sync/clickhouse-master", B), pull("sync/clickhouse-master", ZERO, merged=False),
                 pull("sync/clickhouse-master", "c" * 40, repo="someone/chdb-core"), pull("gone", "d" * 40, repo=None)]
        with unittest.mock.patch.object(publish, "gh", return_value=publish.json.dumps(pulls)):
            self.assertTrue(publish.is_sync_merge("chdb-io/chdb-core", B))
            self.assertFalse(publish.is_sync_merge("chdb-io/chdb-core", A))         # another branch
            self.assertFalse(publish.is_sync_merge("chdb-io/chdb-core", ZERO))      # closed, not merged
            self.assertFalse(publish.is_sync_merge("chdb-io/chdb-core", "c" * 40))  # a fork's branch of that name
            self.assertFalse(publish.is_sync_merge("chdb-io/chdb-core", "d" * 40))

    def test_night_wheels(self):
        self.assertEqual(publish.dev_number("2026-10-15T16:17:59Z"), "2610151617")
        assets = [self.asset(self.linux), self.asset(self.mac), self.asset(self.old), self.asset(self.chdb),
                  self.asset("notes.txt")]
        wheels = publish.night_wheels(assets, "2610151617")
        self.assertEqual([w["platform"] for w in wheels], ["linux-x86_64", "macos-arm64"])  # chdb-core's only
        self.assertEqual([w["name"] for w in publish.night_wheels(assets, "2610151617", "chdb")], [self.chdb])
        self.assertEqual([publish.wheel_project(n) for n in (self.linux, self.chdb, "chdb.tar.gz")], ["chdb-core", "chdb", ""])
        self.assertEqual(wheels[0]["sha256"], "f" * 64)
        self.assertEqual(publish.wheel_platform(self.old), "linux-aarch64")
        self.assertEqual(publish.wheel_platform("chdb_core-26.10.0.dev2610151617-cp39-abi3-win_amd64.whl"),
                         "windows-x86_64")
        self.assertEqual(publish.wheel_version(self.linux), "26.10.0.dev2610151617")

    def test_stale(self):
        assets = [self.asset(self.linux), self.asset(self.mac), self.asset(self.old), self.asset(self.chdb),
                  self.asset(self.old_chdb), self.asset("notes.txt")]
        self.assertEqual(publish.stale(assets, 1), sorted([self.old, self.old_chdb]))  # chdb goes with its night
        self.assertEqual(publish.stale(assets, 2), [])
        self.assertEqual(publish.dev_of(self.old), 2609010930)

    def test_pep503(self):
        pages = publish.pep503_pages("chdb-io/chdb-core", [self.asset(self.linux), self.asset(self.chdb),
                                                            self.asset("notes.txt")])
        project = pages["simple/chdb-core/index.html"]
        self.assertIn(f"https://github.com/chdb-io/chdb-core/releases/download/nightly/{self.linux}#sha256=", project)
        self.assertNotIn("notes.txt", project)
        self.assertNotIn(self.chdb, project)
        self.assertIn(self.chdb, pages["simple/chdb/index.html"])
        self.assertIn('href="chdb-core/"', pages["simple/index.html"])
        self.assertIn('href="chdb/"', pages["simple/index.html"])
        # No chdb nightly yet: no page for it.
        self.assertNotIn("simple/chdb/index.html", publish.pep503_pages("o/r", [self.asset(self.linux)]))

    def test_release_notes(self):
        night = {"version": "26.10.0.dev2610151617", "head_sha": A, "date": "2026-10-15", "wheels": [{}],
                 "chdb": {"status": "published", "version": "4.5.0.dev2610151617", "commit": B}}
        notes = publish.release_notes(night, "https://n.example/", 20)
        self.assertIn("pip install --pre --extra-index-url https://n.example/simple chdb-core\n", notes)
        self.assertIn("pip install --pre --extra-index-url https://n.example/simple chdb\n", notes)
        self.assertIn(f"chdb `4.5.0.dev2610151617` is chdb-io/chdb@{B[:12]}", notes)
        night["chdb"]["status"] = "failed"
        self.assertNotIn("chdb-io/chdb@", publish.release_notes(night, "", 20))


class Reporting(unittest.TestCase):
    def test_junit_rows(self):
        xml = (
            '<?xml version="1.0"?><testsuite name="s">'
            '<testcase classname="test_a.T" name="test_ok" time="0.5"/>'
            '<testcase classname="test_a.T" name="test_bad" time="1"><failure message="x">t</failure></testcase>'
            '<testcase classname="test_a.T" name="test_skip" time="0"><skipped/></testcase>'
            "</testsuite>"
        )
        with tempfile.TemporaryDirectory() as tmp:
            # As the wheel workflows lay them out: CHDB_JUNIT_DIR per Python and pandas.
            (Path(tmp) / "py3.9-pandas_3.0").mkdir()
            (Path(tmp) / "py3.9-pandas_3.0" / "main-shard-1.xml").write_text(xml)
            rows = report.junit_rows(Path(tmp), "linux-x86_64", {"date": "2026-10-12", "head_sha": B})
        statuses = collections.Counter(r["status"] for r in rows)
        self.assertEqual(statuses, {"passed": 1, "failure": 1, "skipped": 1})
        self.assertEqual(rows[1]["test"], "test_a.T.test_bad")
        self.assertEqual(rows[0]["suite"], "py3.9-pandas_3.0/main-shard-1")

    def test_run_logs_and_failure_tail(self):
        log = "\n".join([f"line {i}" for i in range(1000)] + ["##[error]Process completed with exit code 1."]
                        + [f"cleanup {i}" for i in range(2000)])
        jobs = '[{"id": 7, "name": "build", "conclusion": "failure"}, {"id": 8, "name": "gate", "conclusion": "success"}]'
        with unittest.mock.patch.object(report, "gh", return_value=jobs), \
                unittest.mock.patch.object(report, "job_log", lambda repo, job: log if job == 7 else "gate ok"):
            runs = report.run_logs("o/r", 1)
        self.assertEqual([(j["name"], j["conclusion"]) for j in runs], [("build", "failure"), ("gate", "success")])
        joined = report.joined_log(runs)
        self.assertIn("==> build (failure)\nline 0", joined)
        self.assertIn("cleanup 1999", joined)  # the complete log
        self.assertIn("==> gate (success)\ngate ok", joined)
        tail = report.failure_tail(runs).splitlines()
        self.assertEqual(tail[-1], "##[error]Process completed with exit code 1.")
        self.assertEqual(len(tail), nightly_data.LOG_TAIL_LINES + 1)  # the header, then the lines
        self.assertNotIn("cleanup 0", tail)
        self.assertEqual(report.failure_tail([runs[1]]), "")  # nothing failed
        self.assertEqual(nightly_data.error_tail("a\nb\n", 1), "b\n")  # no error: the end

    def test_job_log_follows_the_redirect_without_the_token(self):
        redirect = report.urllib.error.HTTPError("https://api.github.com/x", 302, "Found",
                                                 {"Location": "https://blob.example/log?sig=1"}, None)
        opener = unittest.mock.MagicMock()
        opener.open.side_effect = redirect
        body = unittest.mock.MagicMock()
        body.__enter__.return_value.read.return_value = "\ufeffline 1\n\x1b[36;1mline 2\n".encode()
        with unittest.mock.patch.dict(os.environ, {"GH_TOKEN": "t0ken"}), \
                unittest.mock.patch.object(report.urllib.request, "build_opener", return_value=opener), \
                unittest.mock.patch.object(report.urllib.request, "urlopen", return_value=body) as urlopen:
            log = report.job_log("o/r", 7)
        request = opener.open.call_args[0][0]
        self.assertEqual(request.full_url, "https://api.github.com/repos/o/r/actions/jobs/7/logs")
        self.assertEqual(request.get_header("Authorization"), "Bearer t0ken")
        urlopen.assert_called_once_with("https://blob.example/log?sig=1", timeout=300)  # no token
        self.assertIn("\x1b[36;1mline 2", log)  # escape sequences and all
        jobs = '[{"id": 7, "name": "build", "conclusion": "success"}]'
        with unittest.mock.patch.object(report, "gh", return_value=jobs), \
                unittest.mock.patch.object(report, "job_log", side_effect=OSError("timed out")):
            self.assertEqual(report.run_logs("o/r", 1)[0]["log"], "(the log did not download: timed out)\n")

    def test_store_nights(self):
        self.assertEqual(nightly_data.lit("it's"), "'it\\'s'")
        with tempfile.TemporaryDirectory() as tmp, unittest.mock.patch.dict(os.environ, {"NIGHTLY_S3_URL": ""}):
            local = report.Store(Path(tmp), "2026-10-15")
            self.assertFalse(local.remote)
            self.assertTrue(local.nights("runs", "x UInt8").startswith(f"file('{tmp}/store/runs/*.parquet'"))
        with unittest.mock.patch.dict(os.environ, {"NIGHTLY_S3_URL": "https://b.s3.ap-southeast-1.amazonaws.com/"}):
            remote = report.Store(Path("/w"), "2026-10-15").nights("runs", "x UInt8")
        # The bucket's earlier nights, but not this one, which a new publication rewrites.
        self.assertEqual(remote, "(SELECT * FROM s3('https://b.s3.ap-southeast-1.amazonaws.com/runs/*.parquet', "
                                 "'Parquet', 'x UInt8') WHERE date != '2026-10-15' UNION ALL SELECT * FROM "
                                 "file('/w/store/runs/2026-10-15.parquet', 'Parquet', 'x UInt8'))")

    def test_latest(self):
        night = {"date": "2026-10-15", "head_sha": A, "version": "26.10.0.dev2610151617", "upstream_commit": B,
                 "sync_conclusion": "", "sync_url": "", "sync_created_at": "", "chdb_version": "4.5.0.dev2610151617",
                 "chdb_commit": B, "chdb_status": "published", "engine": "26.9.0", "generated_at": "2026-10-15T20:00:00Z"}
        runs = [{"platform": "macos-arm64", "conclusion": "failure", "duration_min": 9.5, "tests_total": 3,
                 "tests_failed": 1, "url": "u", "wheel_bytes": 3 * 1048576}]
        doc = nightly_data.latest(night, runs, [], repo="o/r", site_url="https://n.example/",
                                  logs={"macos-arm64": {"log": "L", "error_log": "E"}, "chdb": {"log": "C"}})
        self.assertEqual([p["platform"] for p in doc["platforms"]], nightly_data.PLATFORMS)
        mac = doc["platforms"][2]
        self.assertEqual((mac["conclusion"], mac["wheel_mb"], mac["log"], mac["error_log"]), ("failure", 3.0, "L", "E"))
        self.assertEqual(doc["platforms"][0]["conclusion"], "missing")
        self.assertIsNone(doc["sync"]["last_run"])
        self.assertEqual(doc["sync"]["upstream_url"], f"https://github.com/ClickHouse/ClickHouse/commit/{B}")
        self.assertEqual(doc["chdb"]["commit_url"], f"https://github.com/chdb-io/chdb/commit/{B}")
        self.assertEqual(doc["chdb"]["log"], "C")
        self.assertEqual(doc["install"]["index_url"], "https://n.example/simple")


class ChdbNightly(unittest.TestCase):
    pyproject = """[project]
name = "chdb"
version = "3.7.0"
dependencies = [
    "chdb-core>=26.7.0",
    "pandas>=2.1.0",
]

[project.optional-dependencies]
durable = ["boto3>=1.36", "chdb-core>=26.7.3"]
"""

    def test_next_dev_version(self):
        self.assertEqual(chdb_nightly.next_dev_version("4.4.0", "2610180851"), "4.5.0.dev2610180851")
        self.assertEqual(chdb_nightly.next_dev_version("4.9.12", "1"), "4.10.0.dev1")
        with self.assertRaises(ValueError):
            chdb_nightly.next_dev_version("latest", "1")

    def test_pin(self):
        text = chdb_nightly.pin(self.pyproject, "4.5.0.dev1", "26.10.0.dev1")
        self.assertIn('version = "4.5.0.dev1"', text)
        self.assertIn('"chdb-core==26.10.0.dev1",', text)
        self.assertIn('durable = ["boto3>=1.36", "chdb-core>=26.7.3"]', text)  # an extra keeps its floor
        with self.assertRaises(ValueError):
            chdb_nightly.pin(self.pyproject.replace('"chdb-core>=26.7.0",', ""), "4.5.0.dev1", "26.10.0.dev1")
        source = 'x = 1\n__version__ = "3.7.0"\n'
        self.assertEqual(chdb_nightly.set_module_version(source, "4.5.0.dev1"), 'x = 1\n__version__ = "4.5.0.dev1"\n')

    def test_a_night_with_a_wheel_gets_a_chdb_nightly(self):
        with tempfile.TemporaryDirectory() as tmp:
            work, src = Path(tmp) / "work", Path(tmp) / "src"
            work.mkdir()
            subprocess.run(["git", "init", "-q", str(src)], check=True)
            subprocess.run(["git", "-C", str(src), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q",
                            "--allow-empty", "-m", "x"], check=True)
            results = {}
            for wheels in ([], [{"platform": "macos-arm64"}]):
                night = {"date": "2026-10-15", "version": "26.10.0.dev1", "wheels": wheels}
                (work / "night.json").write_text(json.dumps(night))
                with unittest.mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r"}), \
                        unittest.mock.patch.object(chdb_nightly, "build", return_value={"status": "published"}) as build:
                    self.assertEqual(chdb_nightly.main(["--work", str(work), "--src", str(src)]), 0)
                results[len(wheels)] = (json.loads((work / "night.json").read_text())["chdb"], build.called)
        self.assertEqual(results[0][0]["status"], "skipped")  # no chdb-core to pin to
        self.assertFalse(results[0][1])
        self.assertEqual(results[1][0]["status"], "published")  # one platform is enough
        self.assertEqual(len(results[1][0]["commit"]), 40)


class Api(unittest.TestCase):
    def call(self, path, query=None, method="GET"):
        return api.route(method, path, query or {}, "https://f.example")

    def test_routes(self):
        with unittest.mock.patch.object(api, "engine", return_value=types.SimpleNamespace(__version__="26.9.0")):
            self.assertEqual(json.loads(self.call("/health")["body"])["engine"], "26.9.0")
        self.assertEqual(self.call("/latest", method="POST")["statusCode"], 405)
        self.assertEqual(self.call("/nope")["statusCode"], 404)
        # Rejected before any query runs.
        self.assertEqual(self.call("/history", {"days": "x"})["statusCode"], 400)
        self.assertEqual(self.call("/history", {"days": "366"})["statusCode"], 400)
        for path in ("/logs/2026-10-15/windows", "/logs/yesterday/linux-x86_64", "/logs/2026-10-15/../x"):
            self.assertEqual(self.call(path)["statusCode"], 404, path)

    def test_logs(self):
        log = "\n".join([f"line {i}" for i in range(500)] + ["##[error]boom", "cleanup"])
        body = types.SimpleNamespace(read=lambda: gzip.compress(log.encode()))
        with unittest.mock.patch.object(api, "_s3") as s3:
            s3.get_object.return_value = {"Body": body}
            full = self.call("/logs/2026-10-15/linux-x86_64")
            s3.get_object.assert_called_with(Bucket=api.BUCKET, Key="logs/2026-10-15/linux-x86_64.txt.gz")
            tail = self.call("/logs/2026-10-15/linux-x86_64", {"tail": "error"})
        # Passed on compressed, for the browser to inflate.
        self.assertTrue(full["isBase64Encoded"])
        self.assertEqual(full["headers"]["Content-Encoding"], "gzip")
        self.assertEqual(gzip.decompress(api.base64.b64decode(full["body"])).decode(), log)
        self.assertTrue(tail["body"].endswith("##[error]boom\n"))
        self.assertEqual(len(tail["body"].splitlines()), nightly_data.LOG_TAIL_LINES)


if __name__ == "__main__":
    unittest.main()
