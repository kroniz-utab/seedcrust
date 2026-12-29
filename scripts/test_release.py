#!/usr/bin/env python3
"""scripts/release.sh with stub `gh`, `git`, `docker` and `crustcomp`: nothing leaves this machine."""

import hashlib
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "release.sh"
SHA = "a" * 40
OLD_ID = "458851269"
OLD_TAG = "7b19760092d4fc9cda834a646a50ff6e1b955b63"
URL = "https://github.com/kroniz-utab/seedcrust/releases/download/v0.1.0"
PLUGINS = ["seedcrust", "crustarc", "crust-watcher", "crust-fdsnws"]
OLD_DRAFT = f"{OLD_ID} true 2026-11-26T01:51:40Z"

# `gh` and `git` calls are numbered; one of them can fail or signal the script.
STUB = r"""#!/usr/bin/env bash
cmd=$(basename "$0"); a="$*"; S=$STATE
if [[ $cmd == gh || $cmd == git ]]; then
  n=$(($(cat $S/n) + 1)); echo $n >$S/n; echo "$cmd $a" >>$S/log
  [[ $n != "${FAIL_AT:-}" ]] || exit 1
  [[ $n != "${TERM_AT:-}" ]] || kill -TERM "$(cat $S/pid)"
  [[ -z "${FAIL_ON:-}" || "$cmd $a" != *"$FAIL_ON"* ]] || exit 1
  [[ -z "${TERM_ON:-}" || "$cmd $a" != *"$TERM_ON"* ]] || kill -TERM "$(cat $S/pid)"
fi
case "$cmd $a" in
  "git remote get-url"*) echo "${ORIGIN:-git@github.com:kroniz-utab/seedcrust.git}" ;;
  "git ls-remote"*'^{}') [[ ! -s $S/tag ]] || printf '%s\trefs/tags/v0.1.0^{}\n' "$(cut -d' ' -f2 $S/tag)" ;;
  "git ls-remote"*) [[ ! -s $S/tag ]] || printf '%s\trefs/tags/v0.1.0\n' "$(cut -d' ' -f1 $S/tag)" ;;
  "git push"*:refs/tags/*) rm $S/tag ;;
  "git push origin refs/tags/"*) echo "newobject $SHA" >$S/tag ;;
  git*) ;;
  "gh api -X PUT"*) echo "${6#enforcement=}" >$S/ruleset-${4##*/}; echo "${6#enforcement=}" ;;
  "gh api -X DELETE"*) echo "${4##*/}" >>$S/deleted; : >$S/releases ;;
  "gh api -X PATCH"*) echo yes >$S/published; echo false ;;
  "gh api repos/"*/rulesets/*) cat $S/ruleset-${2##*/} ;;
  "gh api repos/"*"/rulesets "*) [[ $a == *freeze-stable* ]] && id=11 || id=22; echo "$id $(cat $S/ruleset-$id)" ;;
  "gh api repos/"*"/releases "*) cat $S/releases ;;
  "gh api repos/"*/releases/$OLD_ID*) echo "${RECHECK:-true 2026-11-26T01:51:40Z}" ;;
  "gh api repos/"*/releases/99*) echo false; cat $S/assets ;;
  "gh api repos/"*/commits/*) echo $SHA ;;
  "gh api repos/"*/compare/*) echo 3 ;;
  "gh run list"*) echo 5 ;;
  "gh release create"*) echo "99 true 2027-01-01T00:00:00Z" >$S/releases
    for f in "$@"; do [[ $f != *.toml && $f != *.zst ]] || basename "$f" >>$S/assets; done ;;
  "gh release download"*) d=${@: -1}; mkdir -p "$d"; cp $FIXTURE/marketplace.toml $FIXTURE/dist/* "$d" ;;
  gh*) ;;
  docker*) mkdir -p target/x86_64-unknown-linux-musl/release
    for b in seedcrust crustarc crust-watcher crust-fdsnws; do
      printf '#!/bin/sh\necho %s 0.1.0\n' $b >target/x86_64-unknown-linux-musl/release/$b
      chmod +x target/x86_64-unknown-linux-musl/release/$b
    done ;;
  file*) echo "statically linked" ;;
esac
"""

PACKAGE = """#!/usr/bin/env bash
while [[ $# -gt 0 ]]; do case $1 in --output) o=$2 ;; --dist-dir) d=$2 ;; esac; shift; done
mkdir -p "$d"; cp $FIXTURE/dist/* "$d"; cp $FIXTURE/marketplace.toml "$o"
"""


class Run:
    def __init__(self, base, command, releases=OLD_DRAFT, tag=f"{OLD_TAG} {'b' * 40}", **env):
        directory = Path(tempfile.mkdtemp(dir=base))
        state, checkout = directory / "state", directory / "checkout"
        state.mkdir()
        (checkout / "scripts").mkdir(parents=True)
        (checkout / "Cargo.toml").write_text('version = "0.1.0"\n')
        (checkout / "CHANGELOG.md").write_text("## [0.1.0]\n- notes\n")
        package = checkout / "scripts/package-marketplace.sh"
        package.write_text(PACKAGE)
        package.chmod(0o755)
        for name, text in [("n", "0"), ("log", ""), ("releases", releases), ("tag", tag),
                           ("ruleset-11", "active"), ("ruleset-22", "active")]:
            (state / name).write_text(f"{text}\n" if text else "")
        env = {
            **os.environ,
            "PATH": f"{base}/bin:{os.environ['PATH']}",
            "STATE": str(state),
            "FIXTURE": f"{base}/fixture",
            "SHA": SHA,
            "OLD_ID": OLD_ID,
            "TMPDIR": str(directory),
            "CI_POLL_SECONDS": "0",
            **env,
        }
        done = subprocess.run(
            ["bash", "-c", f'echo $$ >"$STATE/pid"; exec bash "{SCRIPT}" {command} 0.1.0'],
            cwd=checkout, env=env, capture_output=True, text=True, timeout=60,
        )
        self.code, self.output = done.returncode, done.stdout + done.stderr
        self.state = state

    def read(self, name):
        path = self.state / name
        return path.read_text().strip() if path.exists() else ""

    @property
    def log(self):
        return self.read("log").splitlines()

    @property
    def rulesets(self):
        return [self.read("ruleset-11"), self.read("ruleset-22")]

    def disabled_something(self):
        return any("enforcement=disabled" in line for line in self.log)


class ReleaseScript(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        base = cls.base = Path(cls.tmp.name)
        for directory in ["bin", "fixture/dist", "fixture/src"]:
            (base / directory).mkdir(parents=True)
        stub = base / "bin/stub"
        stub.write_text(STUB)
        stub.chmod(0o755)
        for name in ["gh", "git", "docker", "file", "crustcomp"]:
            (base / "bin" / name).symlink_to(stub)
        texts = ["LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"]
        for text in texts:
            (base / "fixture/src" / text).write_text("text\n")
        catalog = ""
        for plugin in PLUGINS:
            archive = base / f"fixture/dist/{plugin}-0.1.0.tar.zst"
            subprocess.run(["tar", "--zstd", "-C", base / "fixture/src", "-cf", archive, *texts], check=True)
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            catalog += (f'[[plugins]]\nname = "{plugin}"\nversion = "0.1.0"\n'
                        f'archive = "{URL}/{archive.name}"\nsha256 = "{digest}"\n')
        (base / "fixture/marketplace.toml").write_text(catalog)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def run_script(self, command, **kwargs):
        return Run(self.base, command, **kwargs)

    def assert_safe(self, run, what):
        """Whatever happened: restores tried and effective, and only the old release deleted."""
        if run.disabled_something():
            for ruleset in ["11", "22"]:
                self.assertTrue(
                    any(f"rulesets/{ruleset} -f enforcement=active" in line for line in run.log),
                    f"{what}: no restore of {ruleset}\n{run.output}",
                )
        self.assertEqual(run.rulesets, ["active", "active"], f"{what}\n{run.output}")
        self.assertIn(run.read("deleted"), ["", OLD_ID], what)

    def assert_nothing_changed(self, run):
        self.assertFalse(run.disabled_something(), run.log)
        self.assertEqual(run.read("deleted"), "")
        self.assertEqual(run.read("published"), "")
        changes = ("git push", "gh release create", "gh pr merge")
        self.assertEqual([c for c in run.log if c.startswith(changes)], [])

    def test_success(self):
        promote = self.run_script("promote")
        self.assertEqual(promote.code, 0, promote.output)
        self.assert_safe(promote, "promote")
        publish = self.run_script("publish")
        self.assertEqual(publish.code, 0, publish.output)
        self.assert_safe(publish, "publish")
        self.assertEqual(publish.read("deleted"), OLD_ID)
        self.assertEqual(publish.read("tag"), f"newobject {SHA}")
        self.assertEqual(publish.read("published"), "yes")

    def test_every_call_failing_or_signalled(self):
        for command in ["promote", "publish"]:
            calls = self.run_script(command).log
            publish_at = next((i for i, c in enumerate(calls, 1) if "-X PATCH" in c), 0)
            for n, call in enumerate(calls, 1):
                for variable in ["FAIL_AT", "TERM_AT"]:
                    what = f"{command} {variable}={n}: {call}"
                    run = self.run_script(command, **{variable: str(n)})
                    self.assert_safe(run, what)
                    # A restore call may fail or be signalled without failing the run: signals are
                    # ignored then, and only what the ruleset reads back counts.
                    restoring = call.endswith("-q .enforcement") and "enforcement=disabled" not in call
                    if not restoring:
                        self.assertNotEqual(run.code, 0, f"{what}\n{run.output}")
                        if variable == "FAIL_AT" and n <= publish_at:
                            self.assertEqual(run.read("published"), "", what)

    def test_signal_while_waiting_for_ci(self):
        for command in ["promote", "publish"]:
            run = self.run_script(command, TERM_ON="run watch")
            self.assertEqual(run.code, 143, run.output)
            self.assert_nothing_changed(run)

    def test_a_plugin_left_at_another_version_is_not_published(self):
        fixture = self.base / "fixture-dev"
        shutil.copytree(self.base / "fixture", fixture)
        old, new = "crustarc-0.1.0.tar.zst", "crustarc-0.1.0-dev.tar.zst"
        (fixture / "dist" / old).rename(fixture / "dist" / new)
        catalog = (fixture / "marketplace.toml").read_text().replace(old, new)
        catalog = catalog.replace('name = "crustarc"\nversion = "0.1.0"',
                                  'name = "crustarc"\nversion = "0.1.0-dev"')
        (fixture / "marketplace.toml").write_text(catalog)
        run = self.run_script("publish", FIXTURE=str(fixture))
        self.assertNotEqual(run.code, 0)
        self.assertIn("('crustarc', '0.1.0-dev')", run.output)
        self.assertEqual(run.read("published"), "")
        self.assert_safe(run, "wrong version")

    def test_leftover_draft_stops(self):
        for releases in ["5 true 2027-01-01T00:00:00Z", f"{OLD_ID} true 2027-01-01T00:00:00Z",
                         f"{OLD_DRAFT}\n5 true 2027-01-01T00:00:00Z"]:
            run = self.run_script("publish", releases=releases)
            self.assertNotEqual(run.code, 0)
            self.assertIn("Delete: gh api -X DELETE", run.output)
            self.assert_nothing_changed(run)

    def test_published_release_stops(self):
        run = self.run_script("publish", releases=f"{OLD_ID} false 2026-11-26T01:51:40Z")
        self.assertNotEqual(run.code, 0)
        self.assert_nothing_changed(run)

    def test_old_draft_published_before_the_delete(self):
        run = self.run_script("publish", RECHECK="false 2026-11-26T01:51:40Z")
        self.assertNotEqual(run.code, 0)
        self.assert_nothing_changed(run)

    def test_tag_exists(self):
        run = self.run_script("publish", releases="", tag=f"other {'b' * 40}")
        self.assertNotEqual(run.code, 0)
        self.assert_nothing_changed(run)
        # A second run after the new tag was pushed: the tag is kept, nothing is disabled.
        again = self.run_script("publish", releases="", tag=f"newobject {SHA}")
        self.assertEqual(again.code, 0, again.output)
        self.assertFalse(again.disabled_something())

    def test_wrong_origin(self):
        run = self.run_script("publish", ORIGIN="git@github.com:someone/fork.git")
        self.assertNotEqual(run.code, 0)
        self.assert_nothing_changed(run)

    def test_ruleset_cannot_be_read(self):
        run = self.run_script("publish", FAIL_ON="freeze-release-tags")
        self.assertNotEqual(run.code, 0)
        self.assert_nothing_changed(run)

    def test_restore_of_the_first_ruleset_fails(self):
        # Signalled during the merge, and the stable ruleset cannot be read back afterwards.
        run = self.run_script("promote", TERM_ON="pr merge",
                              FAIL_ON="gh api repos/kroniz-utab/seedcrust/rulesets/11 -q")
        self.assertEqual(run.code, 143, run.output)
        self.assertIn("NOT RESTORED: ruleset phase0-freeze-stable", run.output)
        self.assertIn("gh api -X PUT repos/kroniz-utab/seedcrust/rulesets/11 -f enforcement=active", run.output)
        self.assertNotIn("NOT RESTORED: ruleset phase0-freeze-release-tags", run.output)
        self.assertEqual(run.read("ruleset-22"), "active")


if __name__ == "__main__":
    unittest.main()
