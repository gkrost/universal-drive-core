#!/usr/bin/env python3
"""Tests of who writes the Gradle cache in build.yml, and how often (#1722).

Run: python3 -I -m unittest discover -s scripts/ci -p 'test_*.py'
"""

import re
import unittest
from pathlib import Path

GITHUB = Path(__file__).resolve().parents[2] / ".github"
WORKFLOW = (GITHUB / "workflows/build.yml").read_text(encoding="utf-8")
ACTION = (GITHUB / "actions/gradle-cache-writer/action.yml").read_text(encoding="utf-8")
GATE = "${{ steps.writer.outputs.write != 'true' }}"


class CacheWriters(unittest.TestCase):
    def test_only_the_two_writer_jobs_can_write_and_only_when_the_action_says_so(self):
        steps = len(re.findall(r"uses: gradle/actions/setup-gradle@", WORKFLOW))
        values = re.findall(r"^ +cache-read-only: (.+)$", WORKFLOW, re.M)
        self.assertEqual(steps, len(values), "a setup-gradle step without cache-read-only writes on main")
        self.assertEqual([GATE, GATE], [v for v in values if v != "true"])
        self.assertEqual(2, len(re.findall(r"uses: \./\.github/actions/gradle-cache-writer$", WORKFLOW, re.M)))

    def test_a_run_off_main_never_writes(self):
        self.assertIn("value: ${{ github.ref == 'refs/heads/main' && ", ACTION)

    def test_the_action_marks_and_looks_up_only_on_main(self):
        guards = re.findall(r"^ +if: (github\.ref == 'refs/heads/main')$", ACTION, re.M)
        self.assertEqual(2, len(guards), "both steps of the action, the date and the lookup, carry the main guard")

    def test_the_codeql_gradle_step_is_read_only(self):
        codeql = (GITHUB / "workflows/codeql.yml").read_text(encoding="utf-8")
        self.assertEqual(1, len(re.findall(r"uses: gradle/actions/setup-gradle@", codeql)))
        rest = re.split(r"uses: gradle/actions/setup-gradle@[0-9a-f]+", codeql, maxsplit=1)[1]
        step = re.split(r"^    - ", rest, maxsplit=1, flags=re.M)[0]
        self.assertIn("cache-read-only: true", step, "the pinned setup-gradle writes on the default branch by default")

    def test_a_second_run_of_the_day_does_not_write(self):
        self.assertIn("steps.marker.outputs.cache-hit != 'true' }}", ACTION)
        key = re.search(r"^ +key: (.+)$", ACTION, re.M).group(1)
        self.assertIn("runner.os", key)
        self.assertIn("steps.day.outputs.date", key)
        self.assertIn("date -u +%F)", ACTION)

    def test_a_dependency_or_toolchain_change_writes_the_same_day(self):
        hashed = re.findall(r"'(core/[^']+)'", re.search(r"hashFiles\((.+?)\)", ACTION).group(1))
        self.assertEqual(3, len(hashed))
        for path in hashed:
            self.assertTrue((GITHUB.parent / path).is_file(), path)

    def test_a_failed_or_cancelled_run_does_not_use_up_the_day(self):
        # actions/cache saves the marker in a post step that runs on success() only; save-always and cache/save do not.
        self.assertIn("uses: actions/cache@", ACTION)
        self.assertNotIn("save-always", ACTION)
        self.assertNotIn("actions/cache/save", ACTION)


if __name__ == "__main__":
    unittest.main()
