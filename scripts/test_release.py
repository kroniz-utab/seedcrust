#!/usr/bin/env python3
"""scripts/publish-release.sh against stub gh, git, file and release-notes.sh: nothing leaves this machine."""

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO = "kroniz-utab/seedcrust"
SHA = "a" * 40
URL = f"https://github.com/{REPO}/releases/download/v0.1.0"
PLUGINS = ["crust-fdsnws", "crust-watcher", "crustarc", "seedcrust"]
ASSETS = sorted(["marketplace.toml", *(f"{p}-0.1.0.tar.zst" for p in PLUGINS)])

# One program for every stub: it keeps the "GitHub" state in state.json and fails call FAIL_AT.
STUB = r'''#!/usr/bin/env -S python3 -I -S
import json, os, shutil, sys
from pathlib import Path
root = Path(os.environ["STUB_ROOT"])
name, args = Path(sys.argv[0]).name, sys.argv[1:]
if name == "file":
    print(args[0] + ": ELF, " + os.environ.get("LINKING", "static-pie linked"))
    sys.exit()
state = json.loads((root / "state.json").read_text())
state["calls"].append(" ".join([name, *args]))
def done(code=0, out=None):
    (root / "state.json").write_text(json.dumps(state))
    if out is not None:
        print(out)
    sys.exit(code)
if len(state["calls"]) == state["fail_at"]:
    done(1)
if name == "git":
    if args[:2] == ["remote", "get-url"]:
        done(out=state["push_url" if "--push" in args else "fetch_url"])
    if args[0] == "ls-remote" and state["tag"]:
        done(out=state["tag"] + "\trefs/tags/v0.1.0^{}")
    done()
if name == "release-notes.sh":
    done(out="- note")
if args[0] == "api":
    path = next(a for a in args if a.startswith("repos/"))
    if path.endswith("/git/refs"):
        state["tag"] = args[-1].split("=")[1]
        done()
    if "releases?" in path:
        rows = ["%s\tv0.1.0\t%s" % (r["id"], str(r["draft"]).lower()) for r in state["releases"]]
        done(out="\n".join(rows))
    release = state["releases"][0]
    if "PATCH" in args:
        release["draft"] = False
        done()
    done(out="\n".join([str(release["draft"]).lower(), *release["assets"]]))
if args[:2] == ["release", "create"]:
    (root / "assets").mkdir()
    for file in (a for a in args if a.startswith("dist/")):
        shutil.copy(file, root / "assets")
    state["releases"].append({"id": 5, "draft": True, "assets": os.listdir(root / "assets")})
if args[:2] == ["release", "download"]:
    for file in (root / "assets").iterdir():
        shutil.copy(file, args[args.index("--dir") + 1])
done()
'''


class PublishRelease(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name) / "run"

    def pack(self, version="0.1.0", says="0.1.0", licence="text\n", binary=True):
        dist, src = self.tmp / "repo/dist", self.tmp / "src"
        dist.mkdir(parents=True)
        src.mkdir()
        catalog = ""
        for plugin in PLUGINS:
            (src / "LICENSE").write_text(licence)
            for text in ("NOTICE", "THIRD-PARTY-LICENSES.txt"):
                (src / text).write_text("text\n")
            # Leaves a mark when it is started.
            (src / plugin).write_text(f"#!/bin/sh\ntouch '{self.tmp}/started'\necho {plugin} {says}\n")
            (src / plugin).chmod(0o755)
            archive = dist / f"{plugin}-0.1.0.tar.zst"
            subprocess.run(["tar", "--zstd", "-C", src, "-cf", archive, *([plugin] if binary else []),
                            "LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"], check=True)
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            catalog += (f'[[plugins]]\nname = "{plugin}"\nversion = "{version}"\n'
                        f'archive = "{URL}/{archive.name}"\nsha256 = "{digest}"\n')
        (dist / "marketplace.toml").write_text(catalog)

    def run_case(self, code=None, args=(), linking="static-pie linked", packed={}, tamper=None, **changes):
        shutil.rmtree(self.tmp, ignore_errors=True)
        (self.tmp / "bin").mkdir(parents=True)
        (self.tmp / "repo/scripts").mkdir(parents=True)
        shutil.copy(ROOT / "scripts/publish-release.sh", self.tmp / "repo/scripts")
        for stub in ("bin/gh", "bin/git", "bin/file", "repo/scripts/release-notes.sh"):
            (self.tmp / stub).write_text(STUB)
            (self.tmp / stub).chmod(0o755)
        url = f"https://github.com/{REPO}.git"
        state = {"calls": [], "fail_at": 0, "fetch_url": url, "push_url": url, "tag": None, "releases": []}
        state.update(changes)
        (self.tmp / "state.json").write_text(json.dumps(state))
        self.pack(**packed)
        if state["releases"]:  # what GitHub already serves
            shutil.copytree(self.tmp / "repo/dist", self.tmp / "assets")
            if tamper:
                tamper(self.tmp / "assets")
        env = dict(os.environ, STUB_ROOT=str(self.tmp), PATH=f"{self.tmp}/bin:{os.environ['PATH']}",
                   TAG="v0.1.0", GITHUB_SHA=SHA, GITHUB_OUTPUT=str(self.tmp / "output"), LINKING=linking)
        done = subprocess.run(["bash", "scripts/publish-release.sh", *args], cwd=self.tmp / "repo", env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60)
        state = json.loads((self.tmp / "state.json").read_text())
        if code is not None:
            self.assertEqual(done.returncode, code, done.stdout)
        self.assertFalse([c for c in state["calls"] if "delete" in c.lower()], state["calls"])
        return done.returncode, done.stdout, state

    def output(self):
        path = self.tmp / "output"
        return path.read_text() if path.exists() else ""

    def published(self, state):
        return [r for r in state["releases"] if not r["draft"]]

    def refused(self, code=1, **changes):
        _, out, state = self.run_case(code, **changes)
        self.assertFalse([c for c in state["calls"] if "-X " in c or "release create" in c], state["calls"])
        return out

    def test_success(self):
        _, _, state = self.run_case(0)
        self.assertEqual(sorted(self.published(state)[0]["assets"]), ASSETS)
        self.assertEqual(self.output(), "published=true\n")
        self.assertFalse((self.tmp / "started").exists())

    def test_every_call_fails_in_turn(self):
        calls = self.run_case(0)[2]["calls"]
        publish = next(i for i, c in enumerate(calls, 1) if "-X PATCH" in c)
        for number, call in enumerate(calls, 1):
            with self.subTest(number=number, call=call):
                code, out, state = self.run_case(fail_at=number)
                self.assertNotEqual(code, 0, out)
                self.assertEqual(self.output(), "")
                if number <= publish:
                    self.assertFalse(self.published(state), out)

    def test_leftover_draft(self):
        out = self.refused(releases=[{"id": 3, "draft": True, "assets": []}])
        self.assertIn("Delete it by hand", out)

    def test_release_exists(self):
        published = {"id": 3, "draft": False, "assets": ASSETS}
        self.refused(0, tag=SHA, releases=[published])
        self.assertEqual(self.output(), "published=true\n")

    def test_release_exists_but_is_bad(self):
        archive = "seedcrust-0.1.0.tar.zst"
        published = {"id": 3, "draft": False, "assets": ASSETS}
        cases = {
            "other bytes": {"tamper": lambda d: (d / archive).write_bytes(b"x")},
            "file missing": {"tamper": lambda d: (d / archive).unlink()},
            "name missing": {"releases": [dict(published, assets=ASSETS[1:])]},
            "read fails": {"fail_at": 6},
        }
        for name, changes in cases.items():
            with self.subTest(name):
                self.refused(tag=SHA, **{"releases": [published], **changes})
                self.assertEqual(self.output(), "")

    def test_tag_exists_elsewhere(self):
        self.refused(0, tag="c" * 40)
        self.assertEqual(self.output(), "")

    def test_tag_exists_on_the_commit(self):
        _, _, state = self.run_case(0, tag=SHA)
        self.assertFalse([c for c in state["calls"] if "git/refs" in c])

    def test_origin_wrong(self):
        self.refused(fetch_url="https://github.com/someone/seedcrust")
        self.refused(push_url="https://github.com/someone/seedcrust")

    def test_bad_assets_stay_a_draft(self):
        cases = [({"packed": {"binary": False}}, "no binary"),
                 ({"packed": {"version": "0.1.0-dev"}}, "0.1.0-dev"),
                 ({"packed": {"licence": ""}}, "empty LICENSE")]
        for changes, reason in cases:
            with self.subTest(reason):
                _, out, state = self.run_case(1, **changes)
                self.assertIn(reason, out)
                self.assertFalse(self.published(state))

    def test_check_runs_the_binaries(self):
        cases = [({"packed": {"says": "0.0.9"}}, "does not say version"),
                 ({"linking": "dynamically linked"}, "not a static binary")]
        for changes, reason in cases:
            with self.subTest(reason):
                _, out, _ = self.run_case(1, args=("check", "dist"), **changes)
                self.assertIn(reason, out)

    def test_check_alone_calls_nobody(self):
        _, _, state = self.run_case(0, args=("check", "dist"))
        self.assertEqual(state["calls"], [])


if __name__ == "__main__":
    unittest.main()
