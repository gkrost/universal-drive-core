#!/usr/bin/env python3
"""Tests of check-groups.py and of the verdict script in build.yml's job `check` (#1722).

Run: python3 -I -m unittest discover -s scripts/ci -p 'test_*.py'
"""

import importlib.util
import itertools
import os
import re
import subprocess
import textwrap
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORKFLOW = (HERE.parents[1] / ".github/workflows/build.yml").read_text(encoding="utf-8")

spec = importlib.util.spec_from_file_location("check_groups", HERE / "check-groups.py")
check_groups = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_groups)

SETTINGS = 'includeGroup(it)\ninclude(\n    "app:a", "app:b", // "app:old"\n    "providers:c",\n)\n'


def workflow(first="app:a", second="app:b providers:c", wide=("false", "true")):
    return (
        "jobs:\n  check-modules:\n    strategy:\n      matrix:\n        include:\n"
        f"          - group: one\n            repo_wide: {wide[0]}\n            modules: {first}\n"
        f"          - group: two\n            repo_wide: {wide[1]}\n            modules: {second}\n"
        "\n  other:\n    modules: app:a\n"
    )


class Groups(unittest.TestCase):
    def test_every_module_once_passes(self):
        self.assertEqual([], check_groups.problems(SETTINGS, workflow()))

    def test_a_module_in_no_group_fails(self):
        self.assertEqual(["providers:c is in no group"], check_groups.problems(SETTINGS, workflow(second="app:b")))

    def test_a_module_included_with_a_space_before_the_parenthesis_fails(self):
        self.assertEqual(
            ["app:extra is in no group"], check_groups.problems(SETTINGS + 'include ("app:extra")\n', workflow())
        )

    def test_a_module_folder_that_no_include_names_fails(self):
        settings = SETTINGS + 'listOf("app:extra").forEach { include(it) }\n'
        self.assertEqual(
            ["app:extra has a build file but is in no group"],
            check_groups.problems(settings, workflow(), ["app:a", "app:b", "app:extra", "providers:c"]),
        )

    def test_the_module_folders_of_this_repository_are_the_included_ones(self):
        root = HERE.parents[1]
        settings = (root / "core/settings.gradle.kts").read_text(encoding="utf-8")
        self.assertEqual(sorted(name for name in check_groups.settings_modules(settings)), check_groups.module_folders(root))

    def test_a_module_in_two_groups_fails(self):
        self.assertEqual(
            ["app:b is in 2 groups or twice in one"], check_groups.problems(SETTINGS, workflow(first="app:a app:b"))
        )

    def test_an_unknown_module_fails(self):
        self.assertEqual(
            ["app:x is not a module of core/settings.gradle.kts"],
            check_groups.problems(SETTINGS, workflow(first="app:a app:x")),
        )

    def test_the_repo_wide_checks_run_in_exactly_one_group(self):
        for wide, count in ((("false", "false"), 0), (("true", "true"), 2)):
            self.assertEqual([f"{count} groups are repo_wide, not one"], check_groups.problems(SETTINGS, workflow(wide=wide)))

    def test_files_that_cannot_be_parsed_fail(self):
        self.assertIn("no include(...) found in core/settings.gradle.kts", check_groups.problems("", workflow()))
        self.assertIn("no `modules:` line found in the check-modules job", check_groups.problems(SETTINGS, "jobs:\n"))


class Verdict(unittest.TestCase):
    def test_only_two_combinations_of_results_pass(self):
        job = check_groups.job_block(WORKFLOW, "check")
        self.assertIn("needs: [changes, check-modules]", job)
        self.assertIn("if: ${{ always() }}", job)
        script = textwrap.dedent(re.search(r"^        run: \|\n((?:(?:          .*)?\n)+)", job, re.MULTILINE).group(1))
        results = ("success", "failure", "cancelled", "skipped")
        passed = set()
        for changes, code, modules in itertools.product(results, ("true", "false", ""), results):
            env = {"PATH": os.environ["PATH"], "CHANGES": changes, "CODE": code, "MODULES": modules}
            # The shell GitHub runs a `run:` step with.
            run = subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True, check=False)
            if run.returncode == 0:
                passed.add((changes, code, modules))
        self.assertEqual({("success", "true", "success"), ("success", "false", "skipped")}, passed)


if __name__ == "__main__":
    unittest.main()
