#!/usr/bin/env python3
"""Fails unless every Gradle module is in exactly one group of build.yml's check-modules job (#1722).

Usage: check-groups.py [REPO_ROOT]. Compares the include(...) calls of core/settings.gradle.kts with the `modules:` lines
of the job's matrix, and the module folders on disk with both, so that a module included in a way this script does not
read is noticed too. Exactly one group must be `repo_wide: true`: it runs the root project's checks.
"""

import re
import sys
from collections import Counter
from pathlib import Path


def settings_modules(settings: str) -> list[str]:
    calls = re.findall(r"^\s*include\s*\(([^)]*)\)", settings, re.MULTILINE)
    return [name.lstrip(":") for call in calls for name in re.findall(r'"([^"]+)"', re.sub(r"//.*", "", call))]


def job_block(workflow: str, job: str) -> str:
    match = re.search(rf"^  {re.escape(job)}:\n((?:(?:    .*)?\n)*)", workflow, re.MULTILINE)
    return match.group(1) if match else ""


def module_folders(root: Path) -> list[str]:
    return sorted(":".join(file.parts[-3:-1]) for file in root.glob("core/*/*/build.gradle.kts"))


def problems(settings: str, workflow: str, folders: list[str] | None = None) -> list[str]:
    modules = settings_modules(settings)
    job = job_block(workflow, "check-modules")
    groups = re.findall(r"^ +(?:- )?modules: (.+)$", job, re.MULTILINE)
    grouped = Counter(name for group in groups for name in group.split())
    found = []
    if not modules:
        found.append("no include(...) found in core/settings.gradle.kts")
    if not groups:
        found.append("no `modules:` line found in the check-modules job")
    found += [f"{name} is in no group" for name in modules if name not in grouped]
    found += [f"{name} is in {count} groups or twice in one" for name, count in grouped.items() if count > 1]
    found += [f"{name} is not a module of core/settings.gradle.kts" for name in grouped if name not in modules]
    found += [f"{name} has a build file but is in no group" for name in folders or [] if name not in grouped and name not in modules]
    repo_wide = len(re.findall(r"^ +(?:- )?repo_wide: true$", job, re.MULTILINE))
    if repo_wide != 1:
        found.append(f"{repo_wide} groups are repo_wide, not one")
    return found


def main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else ".")
    found = problems(
        (root / "core/settings.gradle.kts").read_text(encoding="utf-8"),
        (root / ".github/workflows/build.yml").read_text(encoding="utf-8"),
        module_folders(root),
    )
    for problem in found:
        print(f"::error title=Module groups of check-modules (build.yml)::{problem}")
    if not found:
        print("Every module is in exactly one group.")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
