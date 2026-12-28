"""Checks of the licence gate, copied from kroniz-utab/crustcomp."""
import json
import re
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CRATES_IO = "registry+https://github.com/rust-lang/crates.io-index"
NOTICES = "THIRD-PARTY-LICENSES.txt"

APACHE = ("Apache License\nVersion 2.0, January 2004\n"
          "TERMS AND CONDITIONS FOR USE, REPRODUCTION, AND DISTRIBUTION\n")
MIT = "Permission is hereby granted,\nfree of charge, to any person\n"
# Stands for the texts of all licences, for tests that are not about the content.
ALL_TEXTS = APACHE + MIT + (
    "Permission to use, copy, modify, and/or distribute this software, provided that the above "
    "copyright notice\nRedistribution and use in source and binary forms. Redistributions in binary "
    "form must reproduce. Endorse or promote.\n")


class Gate(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name)
        self.packages = []
        self.deps = []
        self.members = {}  # further workspace members: name -> deps

    def add(self, name, license="MIT", files=("LICENSE",), kind=None, version="1.0.0", text=ALL_TEXTS,
            **extra):
        crate = self.tmp / name
        crate.mkdir()
        for file in files:
            (crate / file).parent.mkdir(exist_ok=True)
            body = text[file] if isinstance(text, dict) else text
            (crate / file).write_text(f"text of {name}/{file}\n{body}")
        self.packages.append({"id": name, "name": name, "version": version, "license": license,
                              "manifest_path": str(crate / "Cargo.toml"), "source": CRATES_IO,
                              "repository": None, **extra})
        self.deps.append({"pkg": name, "dep_kinds": [{"kind": kind}]})

    def run_gate(self, *extra):
        nodes = [{"id": "app", "deps": self.deps}]
        nodes += [{"id": p["id"], "deps": []} for p in self.packages]
        nodes += [{"id": name, "deps": deps} for name, deps in self.members.items()]
        members = [{"id": name, "name": name} for name in ("app", *self.members)]
        meta = self.tmp / "meta.json"
        meta.write_text(json.dumps({"packages": [*members, *self.packages],
                                    "workspace_members": [m["id"] for m in members],
                                    "resolve": {"nodes": nodes}}))
        self.out = self.tmp / NOTICES
        return subprocess.run([sys.executable, "-I", ROOT / "scripts/third-party-licenses.py",
                               meta, self.out, *extra], capture_output=True, text=True)

    def assert_rejected(self, message, *extra):
        result = self.run_gate(*extra)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)
        self.assertFalse(self.out.exists())

    def test_bundles_texts_of_normal_dependencies_only(self):
        self.add("ring", "Apache-2.0 AND ISC", ("LICENSE", "third_party/LICENSE"))
        self.add("dev-only", kind="dev")
        self.add("build-only", kind="build")
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        text = self.out.read_text()
        self.assertIn("text of ring/LICENSE", text)
        self.assertIn("text of ring/third_party/LICENSE", text)
        self.assertNotIn("-only", text)
        self.assertNotIn(str(self.tmp), text)

    def test_reads_a_licenses_directory(self):
        self.add("reuse", files=("LICENSES/MIT.txt",))
        self.assertEqual(self.run_gate().returncode, 0)
        self.assertIn("text of reuse/LICENSES/MIT.txt", self.out.read_text())

    def test_zstd_uses_bsd_and_retains_other_copying_files(self):
        self.add("zstd-sys", "BSD-3-Clause AND BSD-2-Clause", ("zstd/LICENSE", "zstd/COPYING"))
        self.add("other", files=("COPYING",))
        self.assertEqual(self.run_gate().returncode, 0)
        text = self.out.read_text()
        self.assertIn("text of zstd-sys/zstd/LICENSE", text)
        self.assertNotIn("text of zstd-sys/zstd/COPYING", text)
        self.assertIn("text of other/COPYING", text)

    def test_rejects_unreviewed_license(self):
        self.add("copyleft", "GPL-3.0-only")
        self.assert_rejected("copyleft 1.0.0: license 'GPL-3.0-only'")

    def test_rejects_crate_without_license_text(self):
        self.add("bare", files=())
        self.assert_rejected("bare 1.0.0: no license file")

    def assert_text_missing(self, license, **crate):
        self.packages, self.deps = [], []
        (self.tmp / NOTICES).unlink(missing_ok=True)
        self.add(f"gap{len(list(self.tmp.iterdir()))}", license, **crate)
        self.assert_rejected(f"do not hold the text of {license!r}")

    def test_and_needs_every_text(self):
        self.assert_text_missing("Apache-2.0 AND MIT", text=APACHE)
        self.assert_text_missing("(MIT OR Apache-2.0) AND Unicode-3.0", text=MIT)

    def test_a_recognised_file_name_is_not_enough(self):
        self.assert_text_missing("MIT", files=("NOTICE",), text=APACHE)

    def test_a_short_apache_notice_is_not_the_licence(self):
        self.assert_text_missing(
            "Apache-2.0", text="Licensed under the Apache License, Version 2.0\n")

    def test_and_reads_all_files_of_the_crate_and_ignores_comment_marks(self):
        self.add("crust-mseed", "Apache-2.0 AND MIT", ("LICENSE", "NOTICE"),
                 text={"LICENSE": APACHE,
                       "NOTICE": "// Permission is hereby\n// granted, free of charge\n"})
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_or_needs_one_text(self):
        for number, expression in enumerate(("MIT OR Apache-2.0", "MIT/Apache-2.0")):
            self.add(f"either{number}", expression, text=APACHE)
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_text_missing("MIT OR Apache-2.0", text="no licence here\n")

    def test_every_reviewed_licence_has_a_phrase(self):
        gate = runpy.run_path(str(ROOT / "scripts/third-party-licenses.py"))
        names = {word for expression in gate["ALLOWED"]
                 for word in re.findall(r"[^\s()/]+", expression)} - {"AND", "OR", "WITH"}
        self.assertEqual(names - gate["PHRASES"].keys(), set())

    def test_apache_and_mit_keeps_the_mit_text(self):
        self.add("crust-mseed", "Apache-2.0 AND MIT", ("LICENSE", "LICENSE-MIT"))
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("text of crust-mseed/LICENSE-MIT", self.out.read_text())

    def test_title_and_root_package_can_be_chosen(self):
        self.add("of-first")
        self.add("of-second")
        first, second = self.deps
        self.deps = [first]
        self.members = {"second": [second]}
        result = self.run_gate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Third-party software in this", self.out.read_text())
        self.assertIn("of-second", self.out.read_text())

        result = self.run_gate("--title", "Inside second", "--root", "second")
        self.assertEqual(result.returncode, 0, result.stderr)
        text = self.out.read_text()
        self.assertTrue(text.startswith("Inside second\n"), text)
        self.assertIn("of-second", text)
        self.assertNotIn("of-first", text)
        self.out.unlink()
        self.assert_rejected("no workspace package named 'third'", "--root", "third")

    def test_extra_file_is_appended_and_required(self):
        extra = self.tmp / "std.html"
        self.assert_rejected("std.html", extra)
        extra.write_text("rust std notices")
        self.assertEqual(self.run_gate(extra).returncode, 0)
        self.assertIn("rust std notices", self.out.read_text())


if __name__ == "__main__":
    unittest.main()
