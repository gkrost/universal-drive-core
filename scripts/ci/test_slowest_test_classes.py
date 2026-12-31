#!/usr/bin/env python3
"""Tests of slowest-test-classes.py (#1722). Run: python3 -I -m unittest discover -s scripts/ci -p 'test_*.py'"""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "slowest-test-classes.py"
GOOD = '<?xml version="1.0" encoding="UTF-8"?>\n<testsuite name="org.example.GoodTest" time="1.5"/>\n'


def table(files):
    with tempfile.TemporaryDirectory() as root:
        folder = Path(root, "app/a/build/test-results/test")
        folder.mkdir(parents=True)
        for name, text in files.items():
            (folder / f"TEST-{name}.xml").write_text(text, encoding="utf-8")
        return subprocess.run([sys.executable, "-I", str(SCRIPT), root], capture_output=True, text=True, check=False)


class SlowestTestClasses(unittest.TestCase):
    def test_a_file_that_cannot_be_read_is_counted_and_the_others_are_shown(self):
        bad = {
            "unknown encoding": '<?xml version="1.0" encoding="x-no-such"?>\n<testsuite name="B" time="1"/>',
            "cut off": '<testsuite name="B" time="1"',
            "empty": "",
            "no time": '<testsuite name="B"/>',
            "time is no number": '<testsuite name="B" time="soon"/>',
        }
        for case, text in bad.items():
            with self.subTest(case):
                run = table({"Good": GOOD, "Bad": text})
                self.assertEqual(0, run.returncode, run.stderr)
                self.assertIn("| 1.5 | app/a | `org.example.GoodTest` |", run.stdout)
                self.assertIn("1 result file(s) could not be read", run.stdout)

    def test_no_result_files(self):
        run = table({})
        self.assertEqual(0, run.returncode, run.stderr)
        self.assertIn("No test results found.", run.stdout)


if __name__ == "__main__":
    unittest.main()
