#!/usr/bin/env python3
"""Tests of `check_modules.py`: each writes a small crate, and says what the check must find in it."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "check_modules.py"

# `a` uses `b`, `b` a helper: nothing wrong. Everything is reached through the root's re-exports, as in the crate.
CLEAN = {
    "lib.rs": "mod part;\nmod helpers;\nmod contracts;\npub use part::{a, b};\npub use contracts::*;\npub use std::fmt::Debug;\n",
    "part/mod.rs": "pub mod a;\npub mod b;\n",
    "part/a.rs": "use crate::b::B;\npub struct A(B);\n",
    "part/b.rs": "use crate::helpers::text::join;\npub struct B;\nfn of(b: &B) { join(b.0) }\n",
    "helpers/mod.rs": "pub mod text;\npub mod scan;\n",
    "helpers/text.rs": "pub fn join(text: &str) {}\n",
    "helpers/scan.rs": "use crate::helpers::text::join;\npub fn scan(text: &str) { join(text) }\n",
    "contracts/mod.rs": "use crate::a::A;\npub trait Keeps { fn a(&self) -> A; }\n",
}


class Check(unittest.TestCase):
    def check(self, *wanted, **files):
        """Runs the check on the clean crate with `files` (`part__a` is `part/a.rs`) added to or in place of its own."""
        with tempfile.TemporaryDirectory() as folder:
            changed = {name.replace("__", "/") + ".rs": text for name, text in files.items()}
            for name, text in (CLEAN | changed).items():
                path = Path(folder, name)
                path.parent.mkdir(exist_ok=True)
                path.write_text(text, encoding="utf-8")
            done = subprocess.run(
                [sys.executable, SCRIPT, "--src", folder], capture_output=True, text=True, check=False
            )
        self.assertEqual(done.returncode, 1 if wanted else 0, done.stderr)
        for text in wanted:
            self.assertIn(text, done.stderr)

    def test_a_clean_crate_passes(self):
        self.check()

    def test_a_cycle_is_found_through_a_re_export(self):
        self.check("import cycle (2 files", "part/b.rs:1 imports `A`", part__b="use crate::a::A;\npub struct B(A);\n")

    def test_a_cycle_is_found_through_a_path_with_no_use(self):
        self.check("import cycle (2 files", part__b="pub struct B;\nimpl B { fn f() { crate::a::A::new(); } }\n")

    def test_a_cycle_is_found_through_a_glob(self):
        self.check("import cycle (2 files", part__b="use super::a::*;\npub struct B(A);\n")

    def test_a_cycle_inside_the_helpers_is_found(self):
        self.check(
            "import cycle (2 files", helpers__text="use crate::helpers::scan::scan;\npub fn join(t: &str) { scan(t) }\n"
        )

    def test_helpers_import_nothing_of_the_rest(self):
        self.check("helpers/ imports the rest", helpers__text="use crate::a::A;\npub fn join(a: &A) {}\n")

    def test_contracts_do_not_import_helpers(self):
        self.check(
            "contracts/ imports helpers/",
            contracts__mod='pub trait Keeps { fn a(&self) { crate::helpers::text::join("") } }\n',
        )

    def test_a_helper_elsewhere_is_found_with_those_it_calls(self):
        self.check(
            "`outer` is a helper",
            "`inner` is a helper",
            part__a='use crate::b::B;\npub struct A(B);\nconst N: &\'static str = "";\n'
            "fn inner(text: &str) -> &str { N }\nfn outer(a: &str) { inner(a); }\n",
        )

    def test_a_function_with_a_type_or_state_of_its_file_is_no_helper(self):
        self.check(
            part__a="use crate::b::B;\npub struct A(B);\nthread_local! {\n    static SEEN: u8 = 0;\n}\n"
            "fn typed(a: &A) {}\nfn stateful() { SEEN.get(); }\n"
        )

    def test_tests_comments_and_strings_do_not_count(self):
        self.check(
            part__b='//! crate::a::A\npub struct B;\nconst S: &str = "crate::a::A";\n'
            "#[cfg(test)]\nmod tests {\n    use crate::a::A;\n    fn helper() {}\n}\n"
        )

    def test_a_path_it_cannot_resolve_is_an_error(self):
        self.check("cannot tell where `crate::nowhere::X` leads", part__b="use crate::nowhere::X;\npub struct B(X);\n")


if __name__ == "__main__":
    unittest.main()
