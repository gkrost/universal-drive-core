#!/usr/bin/env python3
"""Markdown table of the slowest test classes, from Gradle's TEST-*.xml files (gkrost/universal-drive-core#1722).

Usage: slowest-test-classes.py [ROOT]. Every <module>/build/test-results/<task>/TEST-*.xml under ROOT (default: .)
counts, so it works on whatever set of modules the job ran. A file that cannot be read is counted and named, not fatal.
"""

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

LIMIT = 25


def main() -> None:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else ".")
    rows = []
    unreadable = []
    for file in sorted(root.glob("**/build/test-results/*/TEST-*.xml")):
        parts = file.relative_to(root).parts
        task = parts[-2]
        # A module that runs its tests in a second task (testOnCoreHost) gets a row of its own, named after the task.
        module = "/".join(parts[:-4]) or "."
        if task != "test":
            module += f" ({task})"
        try:
            suite = ET.parse(file).getroot()
            rows.append((float(suite.attrib["time"]), module, suite.attrib["name"]))
        except (OSError, ET.ParseError, LookupError, ValueError):  # LookupError: no `time`, or an encoding Python does not know
            unreadable.append(file.relative_to(root).as_posix())

    print("### Slowest test classes")
    print()
    if rows:
        rows.sort(key=lambda row: (-row[0], row[1], row[2]))
        total = sum(row[0] for row in rows)
        print(f"{min(LIMIT, len(rows))} of {len(rows)} classes; all of them together: {total:.0f} s.")
        print()
        print("| Seconds | Module | Class |")
        print("|---:|---|---|")
        for seconds, module, name in rows[:LIMIT]:
            name = name.replace("|", "\\|")
            print(f"| {seconds:.1f} | {module} | `{name}` |")
    else:
        print("No test results found.")
    if unreadable:
        print()
        print(f"{len(unreadable)} result file(s) could not be read, the first: `{unreadable[0]}`")


if __name__ == "__main__":
    main()
