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
    "part/a.rs": "use crate::b::B;\nstruct A(B);\n",
    "part/b.rs": "use crate::helpers::text::join;\nstruct B;\nfn of(b: &B) { join(b.0) }\n",
    "helpers/mod.rs": "pub mod text;\npub mod scan;\n",
    "helpers/text.rs": "pub fn join(text: &str) {}\n",
    "helpers/scan.rs": "use crate::helpers::text::join;\npub fn scan(text: &str) { join(text) }\n",
    "contracts/mod.rs": "mod keeps;\npub use keeps::*;\n",
    "contracts/keeps.rs": "use crate::a::A;\npub trait Keeps { fn a(&self) -> A; }\n",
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
        self.check("import cycle (2 files", "part/b.rs:1 imports `A`", part__b="use crate::a::A;\nstruct B(A);\n")

    def test_a_cycle_is_found_through_a_path_with_no_use(self):
        self.check("import cycle (2 files", part__b="struct B;\nimpl B { fn f() { crate::a::A::new(); } }\n")

    def test_a_cycle_is_found_through_a_glob(self):
        self.check("import cycle (2 files", part__b="use super::a::*;\nstruct B(A);\n")

    def test_a_cycle_inside_the_helpers_is_found(self):
        self.check(
            "import cycle (2 files", helpers__text="use crate::helpers::scan::scan;\npub fn join(t: &str) { scan(t) }\n"
        )

    def test_helpers_import_nothing_of_the_rest(self):
        self.check("helpers/ imports the rest", helpers__text="use crate::a::A;\npub fn join(a: &A) {}\n")

    def test_helpers_take_only_their_own_types_from_the_contracts(self):
        types = {"contracts__mod": "mod helpers;\nmod sql;\npub use helpers::*;\npub use sql::*;\n"}
        types |= {"contracts__helpers": "pub(crate) struct Digits;\n", "contracts__sql": "pub struct Row;\n"}
        self.check(helpers__text="use crate::contracts::Digits;\npub fn join(d: Digits) {}\n", **types)
        self.check(
            "helpers/ imports the rest", helpers__text="use crate::contracts::Row;\npub fn join(r: Row) {}\n", **types
        )

    def test_helpers_may_use_the_constants_and_a_function_over_them_is_a_helper(self):
        constants = {"contracts__mod": "pub(crate) mod constants;\n"}
        constants |= {"contracts__constants": 'pub(crate) const NAME: &str = "";\n'}
        use = "use crate::contracts::constants;\n"
        self.check(helpers__text=use + "pub fn join(text: &str) { constants::NAME; }\n", **constants)
        self.check(
            "`name` is a helper",
            part__a=use + "use crate::b::B;\nstruct A(B);\nfn name() -> &str { constants::NAME }\n",
            **constants,
        )

    def test_a_function_over_a_helpers_type_is_still_a_helper(self):
        self.check(
            "`digits` is a helper",
            contracts__mod="mod helpers;\npub use helpers::*;\n",
            contracts__helpers="pub(crate) struct Digits;\n",
            part__a="use crate::b::B;\nuse crate::Digits;\nstruct A(B);\nfn digits(d: Digits) {}\n",
        )

    def test_a_public_type_elsewhere_is_found(self):
        self.check("part/b.rs:1: `B` is public: move it", part__b="pub struct B;\n")

    def test_a_type_another_part_uses_is_found(self):
        self.check("part/b.rs:2: `B` is used by other too", other="use crate::b::B;\nfn of(b: B) {}\n")

    def test_an_associated_type_is_no_type_of_the_file(self):
        self.check(part__b="struct B;\nimpl Iterator for B {\n    type Item = u8;\n}\n")

    def test_contracts_do_not_import_helpers(self):
        self.check(
            "contracts/ imports helpers/",
            contracts__keeps='pub trait Keeps { fn a(&self) { crate::helpers::text::join("") } }\n',
        )

    def test_the_errors_among_the_contracts_may_import_helpers(self):
        self.check(
            contracts__errors='pub struct E;\nimpl E { fn a(&self) { crate::helpers::text::join("") } }\n',
            contracts__mod="mod keeps;\nmod errors;\npub use keeps::*;\npub use errors::*;\n",
        )

    def test_a_helper_elsewhere_is_found_with_those_it_calls(self):
        self.check(
            "`outer` is a helper",
            "`inner` is a helper",
            part__a='use crate::b::B;\nstruct A(B);\nconst N: &\'static str = "";\n'
            "fn inner(text: &str) -> &str { N }\nfn outer(a: &str) { inner(a); }\n",
        )

    def test_a_function_with_a_type_or_state_of_its_file_is_no_helper(self):
        self.check(
            part__a="use crate::b::B;\nstruct A(B);\nthread_local! {\n    static SEEN: u8 = 0;\n}\n"
            "fn typed(a: &A) {}\nfn stateful() { SEEN.get(); }\n"
        )

    def test_tests_comments_and_strings_do_not_count(self):
        self.check(
            part__b='//! crate::a::A\nstruct B;\nconst S: &str = "crate::a::A";\n'
            "#[cfg(test)]\nmod tests {\n    use crate::a::A;\n    fn helper() {}\n}\n"
        )

    def test_code_in_a_root_or_a_folders_own_file_is_found(self):
        for code in (
            "fn f() {}",
            "static N: u8 = 0;",
            "impl B {}",
            "mod inner { use std::fmt; }",
            "make!(B);",
            "pub(crate) const N: u8 = 0;",
        ):
            with self.subTest(code):
                self.check("part/mod.rs:3: code in a mod.rs", part__mod="pub mod a;\npub mod b;\n" + code + "\n")
                self.check("lib.rs:7: code in a lib.rs", lib=CLEAN["lib.rs"] + code + "\n")

    def test_declarations_with_attributes_and_comments_are_no_code(self):
        self.check(
            part__mod="//! fn f() {}\n#![deny(missing_docs)]\n/* static */\n#[cfg(any(feature = \"a]\", unix))]\n"
            "pub(crate) mod a;\n#[path = \"b.rs\"]\npub mod b;\nuse std::{\n    fmt,\n    io::{self, Read},\n};\n"
        )

    def test_a_const_fn_is_found_under_its_name(self):
        self.check(
            "import cycle (2 files",
            part__a="use crate::b::B;\nstruct A(B);\nconst fn of(a: A) {}\n",
            part__b="use crate::a::of;\nstruct B;\nfn f(b: B) { of(b) }\n",
        )

    def test_what_a_macro_defines_belongs_to_the_file_that_calls_it(self):
        files = {
            "helpers__text": "macro_rules! joins {\n    ($t:ty) => {\n        pub fn join(text: $t) { let x = 1; }\n    };\n}\n",
            "helpers__scan": "joins!(&str);\n",
            "part__b": "use crate::helpers::scan;\nstruct B;\nfn of(b: &B) { scan::join(b.0) }\n",
        }
        self.check(**files)
        files["helpers__scan"] = ""
        self.check("cannot tell where `scan::join` leads", **files)

    def test_a_path_it_cannot_resolve_is_an_error(self):
        self.check("cannot tell where `crate::nowhere::X` leads", part__b="use crate::nowhere::X;\nstruct B(X);\n")


if __name__ == "__main__":
    unittest.main()
