"""Tests for strip-kotlin-comments.py. Run: python3 -m unittest discover -s scripts/dev -p 'test_*.py'"""
import contextlib
import importlib.util
import io
import pathlib
import sys
import tempfile
import unittest

_script = pathlib.Path(__file__).with_name("strip-kotlin-comments.py")
_spec = importlib.util.spec_from_file_location("strip_kotlin_comments", _script)
skc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(skc)
strip = skc.strip


class SameCode(unittest.TestCase):
    """Pairs a comment-only change must not tell apart."""

    def same(self, a: str, b: str) -> None:
        self.assertEqual(strip(a), strip(b))

    def test_line_comment_reworded(self):
        self.same("val a = 1 // old words\n", "val a = 1 // new\n")

    def test_kdoc_removed_with_its_lines(self):
        self.same("/**\n * Says what.\n */\nfun f() = 1\n", "fun f() = 1\n")

    def test_nested_block_comment(self):
        self.same("val a = /* x /* y */ z */ 1\n", "val a = 1\n")

    def test_url_in_a_string_is_not_a_comment(self):
        self.same('val u = "https://x.example/a" // c\n', 'val u = "https://x.example/a"\n')

    def test_nested_string_in_a_template_keeps_the_scan_in_step(self):
        src = 'val t = "${enc("""{"exp":$exp}""")}.sig" // %s\nval u = "https://x/?a=b"\n'
        self.same(src % "old", src % "new")

    def test_blank_lines_and_indent_do_not_count(self):
        self.same("fun f() {\n    a()\n\n\n    b()\n}\n", "fun f() {\n  a()\n  b()\n}\n")


class CodeChanged(unittest.TestCase):
    """Pairs that differ in code; each was a false pass of an earlier version."""

    def differ(self, a: str, b: str) -> None:
        self.assertNotEqual(strip(a), strip(b))

    def test_a_token(self):
        self.differ("val a = 1\n", "var a = 1\n")

    def test_whitespace_inside_a_string(self):
        self.differ('val pad = "    "\n', 'val pad = "  "\n')

    def test_whitespace_inside_a_raw_string(self):
        self.differ('val q = """\n    SELECT 1\n"""\n', 'val q = """\n   SELECT 1\n"""\n')

    def test_a_line_break_between_statements(self):
        self.differ('fun main() {\n    return\n    println("ran")\n}\n', 'fun main() {\n    return println("ran")\n}\n')

    def test_code_after_a_template_with_a_nested_string(self):
        src = 'val t = "${enc("""{"exp":$exp}""")}.sig"\nval u = "https://x/" + "?a=%s"\n'
        self.differ(src % "b", src % "c")

    def test_a_quote_char_literal(self):
        self.differ("val q = '\"'\nval a = 1\n", "val q = '\"'\nval a = 2\n")

    def test_a_comment_inside_a_template_counts_as_a_change(self):
        # The whole literal is compared verbatim: a false alarm here is safe, a false pass would not be.
        self.differ('val s = "${f( /* a */ 1)}"\n', 'val s = "${f( /* b */ 1)}"\n')

    def test_a_lambda_in_a_template(self):
        src = 'val s = "${xs.map { it + 1 }}" + "%s"\n'
        self.differ(src % "a", src % "b")


class CommentLines(unittest.TestCase):
    """--stats: the physical lines a comment touches."""

    def lines(self, src: str) -> int:
        return skc.comment_lines(src)

    def test_no_comment(self):
        self.assertEqual(0, self.lines("val a = 1\n"))

    def test_a_line_comment_and_a_trailing_comment(self):
        self.assertEqual(2, self.lines("// a\nval a = 1 // b\nval b = 2\n"))

    def test_a_block_comment_counts_every_line_it_spans_blank_ones_too(self):
        self.assertEqual(5, self.lines("/**\n * Says what.\n *\n */\nfun f() = 1 /* x */\n"))

    def test_a_block_comment_and_code_on_one_line_count_once(self):
        self.assertEqual(1, self.lines("val a = /* x */ 1 /* y */ + 2\n"))

    def test_comment_text_in_a_literal_is_no_comment(self):
        self.assertEqual(0, self.lines('val u = "https://x.example/a"\nval q = \'/\'\nval r = """// not\n/* either */"""\n'))

    def test_a_comment_in_a_template_expression_is_code_side(self):
        # The template is part of the string literal, scanned as one: no comment lines are claimed for it.
        self.assertEqual(0, self.lines('val s = "${f( /* a */ 1)}"\n'))

    def test_stats_sums_main_sources_per_module_and_skips_tests_and_build(self):
        with tempfile.TemporaryDirectory() as root:
            root = pathlib.Path(root)
            files = {
                "app/a/src/main/kotlin/p/A.kt": "// 1\nval a = 1\n",
                "app/a/src/main/kotlin/p/B.kt": "/* 1\n2 */\n",
                "app/a/src/test/kotlin/p/T.kt": "// test\n",
                "app/a/build/generated/src/main/G.kt": "// generated\n",
                "providers/b/src/main/kotlin/C.kt": "val c = 1\n",
                "providers/d/src/main/kotlin/D.kt": "// d\n",
            }
            for rel, text in files.items():
                path = root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
            self.assertEqual({"app/a": 3, "providers/b": 0, "providers/d": 1}, skc.stats(str(root)))


class StatsPaths(unittest.TestCase):
    """--stats: the module is the path before src/main RELATIVE to ROOT, and only build output is skipped."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        # A checkout whose ancestor is itself named src/main: the module must not be found up there.
        self.core = pathlib.Path(self._tmp.name) / "src" / "main" / "checkout" / "core"
        for rel, text in {
            "app/cli/src/main/kotlin/Main.kt": "// one\nfun main() = Unit\n",
            "app/cli/src/main/kotlin/build/Build.kt": "// a package named build\nval b = 1\n",
            "app/cli/build/generated/src/main/kotlin/Gen.kt": "// generated\n",
        }.items():
            path = self.core / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")

    def tearDown(self):
        self._tmp.cleanup()

    def printed(self, root, cwd):
        out = skc.subprocess.run(
            [sys.executable, "-I", str(_script), "--stats", root], cwd=cwd, check=True, capture_output=True, text=True
        ).stdout
        return out

    def test_an_absolute_root_under_a_src_main_ancestor_counts_the_module_and_its_build_package(self):
        self.assertEqual("app/cli 2\n", self.printed(str(self.core), self._tmp.name))

    def test_a_relative_root_counts_the_module_and_its_build_package(self):
        self.assertEqual("app/cli 2\n", self.printed(".", str(self.core)))


class RatchetCheck(unittest.TestCase):
    """--check: the verdict of the comment ratchet, from the counts and baselines it is given."""

    def problems(self, now, baseline, base_counts=None, base_baseline=None):
        return skc.check(now, baseline, base_counts, base_baseline, "BASE")[0]

    def test_a_module_over_its_baseline_fails(self):
        self.assertEqual(["app/a grew: 11 comment lines, baseline 10 (+1)"], self.problems({"app/a": 11}, {"app/a": 10}))

    def test_a_module_with_comments_and_no_entry_fails(self):
        self.assertIn("app/n has 3 comment lines and is not in the baseline", self.problems({"app/n": 3}, {})[0])

    def test_a_module_without_comments_needs_no_entry(self):
        self.assertEqual([], self.problems({"app/n": 0}, {}))

    def test_a_module_under_its_baseline_passes_and_is_named(self):
        problems, notes = skc.check({"app/a": 8}, {"app/a": 10}, None, None, "BASE")
        self.assertEqual([], problems)
        self.assertIn("app/a", notes[0])

    def test_with_a_base_a_module_may_not_gain_comments_even_under_its_baseline(self):
        # The slack a cleanup left under the baseline is not spendable: two changes that each spent it would pass
        # alone and leave the merged tree over the baseline, failing the check of every later change.
        self.assertEqual(
            ["app/a gained 2 comment lines against BASE (97, BASE 95): the change may not add comment lines"],
            self.problems({"app/a": 97}, {"app/a": 100}, {"app/a": 95}, {"app/a": 100}),
        )

    def test_with_a_base_a_module_that_loses_comments_passes(self):
        self.assertEqual([], self.problems({"app/a": 90}, {"app/a": 100}, {"app/a": 95}, {"app/a": 100}))

    def test_with_a_base_comments_already_on_the_base_are_not_the_changes_doing(self):
        # Only what the change itself adds is called a gain; a base over its baseline still fails, as `check` does there.
        problems = self.problems({"app/a": 105}, {"app/a": 100}, {"app/a": 105}, {"app/a": 100})
        self.assertEqual(["app/a grew: 105 comment lines, baseline 100 (+5)"], problems)

    def test_with_a_base_a_new_module_with_comments_is_a_gain(self):
        problems = self.problems({"app/n": 2}, {"app/n": 2}, {}, {})
        self.assertIn("app/n gained 2 comment lines against BASE (2, BASE 0): the change may not add comment lines", problems)

    def test_with_a_base_a_module_whose_lines_came_from_another_module_is_a_move(self):
        # A module move takes its comment lines along; the change adds none, so the total is what tells a move from a gain.
        problems, notes = skc.check({"app/s": 100, "app/d": 40}, {"app/s": 100, "app/d": 40}, {"app/s": 140}, {"app/s": 140}, "BASE")
        self.assertEqual([], problems)
        self.assertEqual(1, len([n for n in notes if "app/d" in n and "a move, not a gain" in n]), notes)

    def test_with_a_base_a_move_that_adds_one_line_is_a_gain(self):
        problems = self.problems({"app/s": 101, "app/d": 40}, {"app/s": 101, "app/d": 40}, {"app/s": 140}, {"app/s": 140})
        self.assertIn("app/d gained 40 comment lines against BASE (40, BASE 0): the change may not add comment lines", problems)

    def test_with_a_base_a_moved_module_leaves_no_slack_in_its_new_entry(self):
        problems = self.problems({"app/s": 100, "app/d": 40}, {"app/s": 100, "app/d": 45}, {"app/s": 140}, {"app/s": 140})
        self.assertIn("baseline gained app/d (the baseline only goes down)", problems)

    def test_with_a_base_lines_moved_into_an_existing_module_follow_the_same_rule(self):
        moved = {"app/s": 100, "app/e": 50}, {"app/s": 100, "app/e": 50}, {"app/s": 140, "app/e": 10}, {"app/s": 140, "app/e": 10}
        self.assertEqual([], self.problems(*moved))
        raised = {"app/s": 100, "app/e": 50}, {"app/s": 100, "app/e": 55}, {"app/s": 140, "app/e": 10}, {"app/s": 140, "app/e": 10}
        self.assertIn("baseline raised for app/e: 10 at BASE, 55 here (the baseline only goes down)", self.problems(*raised))

    def test_with_a_base_a_move_into_a_module_with_slack_under_its_entry_passes(self):
        # The entry was not raised, so the slack the module already had under it only shrank.
        slack = {"app/s": 100, "app/e": 50}, {"app/s": 100, "app/e": 60}, {"app/s": 140, "app/e": 10}, {"app/s": 140, "app/e": 60}
        self.assertEqual([], self.problems(*slack))

    def test_with_a_base_a_raised_baseline_value_fails(self):
        self.assertEqual(
            ["baseline raised for app/a: 10 at BASE, 12 here (the baseline only goes down)"],
            self.problems({"app/a": 10}, {"app/a": 12}, {"app/a": 10}, {"app/a": 10}),
        )

    def test_with_a_base_an_added_baseline_entry_fails(self):
        self.assertIn(
            "baseline gained app/n (the baseline only goes down)",
            self.problems({"app/a": 10}, {"app/a": 10, "app/n": 0}, {"app/a": 10}, {"app/a": 10}),
        )

    def test_a_base_without_a_baseline_still_compares_the_counts(self):
        # The change that adds the baseline: its own entries are not "gained", but its sources are still compared.
        self.assertEqual([], self.problems({"app/a": 10}, {"app/a": 10}, {"app/a": 10}, None))
        self.assertEqual(1, len(self.problems({"app/a": 11}, {"app/a": 11}, {"app/a": 10}, None)))


def _git(cwd, *args):
    return skc.subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *args],
        cwd=cwd, check=True, capture_output=True, text=True,
    ).stdout.strip()


class RatchetGit(unittest.TestCase):
    """--check --base REV: the base is read from git, and a ref that git cannot resolve is an error."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = pathlib.Path(self._tmp.name)
        self.core = self.repo / "core"
        _git(self.repo, "init", "-q")
        self.write("core/app/a/src/main/kotlin/A.kt", "// one\nval a = 1\n")
        _git(self.repo, "add", "-A")
        _git(self.repo, "commit", "-q", "-m", "pre-baseline")
        self.pre = _git(self.repo, "rev-parse", "HEAD")
        self.write("core/config/comment-ratchet/baseline.txt", "# header\napp/a 1\n")
        _git(self.repo, "add", "-A")
        _git(self.repo, "commit", "-q", "-m", "baseline")
        self.based = _git(self.repo, "rev-parse", "HEAD")

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, rel, text):
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def run_check(self, *base):
        args = ["--check", str(self.core / "config/comment-ratchet/baseline.txt"), str(self.core), *base]
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
            code = skc.main(args)
        return code, out.getvalue() + err.getvalue()

    def test_stats_at_a_rev_reads_the_committed_tree_not_the_worktree(self):
        self.write("core/app/a/src/main/kotlin/A.kt", "// one\n// two\nval a = 1\n")
        self.write("core/app/a/src/test/kotlin/T.kt", "// test\n")
        self.assertEqual({"app/a": 1}, skc.stats_at(str(self.core), self.based))
        self.assertEqual({"app/a": 2}, skc.stats(str(self.core)))

    def test_a_valid_commit_without_the_baseline_reads_as_none(self):
        self.assertIsNone(skc.file_at(str(self.core), self.pre, "config/comment-ratchet/baseline.txt"))
        self.assertEqual("# header\napp/a 1\n", skc.file_at(str(self.core), self.based, "config/comment-ratchet/baseline.txt"))

    def test_an_invalid_base_ref_is_an_error_not_a_skipped_comparison(self):
        code, out = self.run_check("--base", "no-such-ref")
        self.assertEqual(2, code)
        self.assertIn("no-such-ref", out)

    def test_a_pre_baseline_base_passes_and_says_the_baseline_comparison_was_skipped(self):
        code, out = self.run_check("--base", self.pre)
        self.assertEqual(0, code, out)
        self.assertIn("no baseline at", out)

    def test_a_raised_count_against_the_base_fails(self):
        self.write("core/app/a/src/main/kotlin/A.kt", "// one\n// two\nval a = 1\n")
        self.write("core/config/comment-ratchet/baseline.txt", "# header\napp/a 2\n")
        code, out = self.run_check("--base", self.based)
        self.assertEqual(1, code)
        self.assertIn("app/a gained 1 comment lines against", out)
        self.assertIn("baseline raised for app/a: 1 at", out)

    def test_an_unchanged_tree_passes_against_its_own_commit(self):
        code, out = self.run_check("--base", self.based)
        self.assertEqual(0, code, out)

    def test_a_broken_baseline_line_is_an_error(self):
        self.write("core/config/comment-ratchet/baseline.txt", "# header\napp/a one\n")
        code, out = self.run_check()
        self.assertEqual(2, code)
        self.assertIn("app/a one", out)


if __name__ == "__main__":
    unittest.main()
