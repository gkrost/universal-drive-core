#!/usr/bin/env python3
"""Print a Kotlin file with its comments removed, to check that a comment-only change leaves the code untouched.

The stripped form of a file must be identical before and after such a change. String and char literals (regular,
raw, with templates) stay verbatim, whitespace inside them included; // and nested /* */ comments are dropped; a
`${...}` template is scanned as code. Between code tokens a run of whitespace becomes one space, or one newline when
it holds a line break: a line break can end a Kotlin statement (`return` / `f()` on two lines is not `return f()`).

Usage: strip-kotlin-comments.py FILE                    print the stripped form
       strip-kotlin-comments.py --ref REV PATH [PATH...]  compare each PATH against its version at REV; prints
                                                          "ok" or "CODE CHANGED" per path, exits 1 if any changed
       strip-kotlin-comments.py --stats ROOT              print "<module> <comment lines>" per module under ROOT,
                                                          sorted by module (the input of the comment ratchet)
       strip-kotlin-comments.py --check BASELINE ROOT [--base REV]
                                                          the comment ratchet (core/gradle/comment-ratchet.gradle.kts):
                                                          exits 1 when a module is over BASELINE or has comments and no
                                                          entry; with --base also when a module has more comment lines
                                                          than at REV, or BASELINE is higher than or adds to REV's.
                                                          A module that gained against REV passes as a move when the
                                                          total over all modules did not grow and its entry is its
                                                          count, or one the change did not raise.
                                                          Exits 2 on an error, a REV git cannot resolve included

--stats counts the physical lines of main sources (ROOT/<module>/src/main/**/*.kt, a module being the path before
`/src/main/`) that carry comment text: every line a `//` or `/* */` comment touches, a trailing comment and the blank
or `*` lines inside a block comment included. A comment-looking text inside a string or char literal is no comment.

--check --base compares a change with the commit it is to merge into (CI: the base branch; locally: the merge base,
`git merge-base HEAD origin/main`). The comparison with REV's counts judges a change by what it adds itself: the slack
a cleanup left under the baseline is not spendable, so changes that pass one by one cannot together put the merged
tree over the baseline. A REV without a baseline (before the ratchet existed) skips only the baseline comparison.
"""
import os
import subprocess
import sys


def block_end(src: str, i: int) -> int:
    n, depth = len(src), 1
    j = i + 2
    while j < n and depth:
        if src.startswith("/*", j):
            depth, j = depth + 1, j + 2
        elif src.startswith("*/", j):
            depth, j = depth - 1, j + 2
        else:
            j += 1
    return j


def char_end(src: str, i: int) -> int:
    n, j = len(src), i + 1
    while j < n and src[j] != "'":
        j += 2 if src[j] == "\\" else 1
    return j + 1


def template_end(src: str, j: int) -> int:
    n, depth = len(src), 1
    while j < n and depth:
        if src[j] == '"':
            j = string_end(src, j)
        elif src[j] == "'":
            j = char_end(src, j)
        elif src.startswith("//", j):
            j = src.find("\n", j)
            j = n if j < 0 else j
        elif src.startswith("/*", j):
            j = block_end(src, j)
        else:
            depth += (src[j] == "{") - (src[j] == "}")
            j += 1
    return j


def string_end(src: str, i: int) -> int:
    n = len(src)
    raw = src.startswith('"""', i)
    j = i + 3 if raw else i + 1
    while j < n:
        if raw and src.startswith('"""', j):
            j += 3
            while j < n and src[j] == '"':  # a raw string may end in extra quotes
                j += 1
            return j
        if not raw and src[j] == "\\":
            j += 2
        elif not raw and src[j] == '"':
            return j + 1
        elif src.startswith("${", j):
            j = template_end(src, j + 2)
        else:
            j += 1
    return n


def segments(src: str):
    """Yields (kind, start, end) over [src]: kind is "literal", "comment" or "code" (one char per code segment)."""
    i, n = 0, len(src)
    while i < n:
        c = src[i]
        if c == '"':
            j = string_end(src, i)
            yield "literal", i, j
        elif c == "'":
            j = char_end(src, i)
            yield "literal", i, j
        elif src.startswith("//", i):
            j = src.find("\n", i)
            j = n if j < 0 else j
            yield "comment", i, j
        elif src.startswith("/*", i):
            j = block_end(src, i)
            yield "comment", i, j
        else:
            j = i + 1
            yield "code", i, j
        i = j


def comment_lines(src: str) -> int:
    """The number of physical lines of [src] that a comment touches."""
    lines = set()
    for kind, i, j in segments(src):
        if kind == "comment":
            first = src.count("\n", 0, i)
            lines.update(range(first, first + src.count("\n", i, j) + 1))
    return len(lines)


class RatchetError(Exception):
    pass


OUTPUT_DIRS = ("build", ".gradle")


def module_of(rel: str):
    """The module of a path relative to ROOT ("app/a" for "app/a/src/main/kotlin/A.kt"), or None if no main source.

    The first src/main of [rel] ends the module; a build output directory before it (build/generated/src/main) is no
    main source, a package named build after it is."""
    if not rel.endswith(".kt"):
        return None
    parts = rel.split("/")
    for i in range(len(parts) - 2):
        if parts[i] == "src" and parts[i + 1] == "main":
            return None if set(OUTPUT_DIRS) & set(parts[:i]) else ("/".join(parts[:i]) or ".")
    return None


def stats_of(files) -> dict:
    """Comment lines summed per module over [files], pairs of (path relative to ROOT, text)."""
    result = {}
    for rel, text in files:
        module = module_of(rel)
        if module is not None:
            result[module] = result.get(module, 0) + comment_lines(text)
    return dict(sorted(result.items()))


def stats(root: str) -> dict:
    """Comment lines of the main sources under [root] on disk, summed per module."""

    def files():
        for dirpath, dirnames, filenames in os.walk(root):
            if "src" not in os.path.relpath(dirpath, root).split(os.sep):  # inside a source tree, build is a package
                dirnames[:] = [d for d in dirnames if d not in OUTPUT_DIRS]
            for name in filenames:
                path = os.path.join(dirpath, name)
                rel = os.path.relpath(path, root).replace(os.sep, "/")
                if module_of(rel) is not None:
                    with open(path, encoding="utf-8") as f:
                        yield rel, f.read()

    return stats_of(files())


def git(root: str, *args: str, data: bytes = None) -> bytes:
    proc = subprocess.run(["git", *args], cwd=root, input=data, capture_output=True)
    if proc.returncode != 0:
        raise RatchetError(f"git {' '.join(args)} failed: {proc.stderr.decode('utf-8', 'replace').strip()}")
    return proc.stdout


def commit_of(root: str, rev: str) -> str:
    proc = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", "--end-of-options", rev + "^{commit}"], cwd=root, capture_output=True
    )
    if proc.returncode != 0:
        raise RatchetError(f"{rev} is no commit git can resolve here")
    return proc.stdout.decode().strip()


def blobs_at(root: str, rev: str, *paths: str):
    """(path relative to [root], blob id) of the files at [rev] under [root], or under [paths] relative to it."""
    out = git(root, "ls-tree", "-r", "-z", commit_of(root, rev), "--", *paths)
    for entry in out.decode("utf-8").split("\0"):
        if entry:
            meta, rel = entry.split("\t", 1)
            kind, oid = meta.split()[1:3]
            if kind == "blob":
                yield rel, oid


def read_blobs(root: str, oids: list) -> list:
    """The texts of [oids], in order, read in one `git cat-file --batch`."""
    out, at, texts = git(root, "cat-file", "--batch", data="".join(o + "\n" for o in oids).encode()), 0, []
    for _ in oids:
        eol = out.index(b"\n", at)
        size = int(out[at:eol].split()[2])
        texts.append(out[eol + 1 : eol + 1 + size].decode("utf-8"))
        at = eol + 1 + size + 1
    return texts


def stats_at(root: str, rev: str) -> dict:
    """Comment lines of the main sources under [root] as committed at [rev], summed per module."""
    files = [(rel, oid) for rel, oid in blobs_at(root, rev) if module_of(rel) is not None]
    return stats_of(zip([rel for rel, _ in files], read_blobs(root, [oid for _, oid in files])))


def file_at(root: str, rev: str, rel: str):
    """The text of [rel] (relative to [root]) at [rev], or None when [rev] has no such file."""
    found = list(blobs_at(root, rev, rel))
    return read_blobs(root, [found[0][1]])[0] if found else None


def parse_baseline(text: str) -> dict:
    result = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        module, _, value = line.rpartition(" ")
        if not module.strip() or not value.isdigit():
            raise RatchetError(f"baseline line {line!r} is not '<module> <count>'")
        result[module.strip()] = int(value)
    return result


def check(now: dict, baseline: dict, base_counts, base_baseline, base_name: str):
    """(problems, notes) of the ratchet. [base_counts] / [base_baseline] are those at [base_name], or None."""
    problems = []
    for module, count in now.items():
        recorded = baseline.get(module)
        if recorded is None and count > 0:
            problems.append(
                f"{module} has {count} comment lines and is not in the baseline: "
                "record it deliberately (./gradlew commentRatchetRecord)"
            )
        elif recorded is not None and count > recorded:
            problems.append(f"{module} grew: {count} comment lines, baseline {recorded} (+{count - recorded})")
    # A change that moves comment lines from one module to another adds none: a module that gained against the base is a
    # move, not a gain, when the total over all modules did not grow. The module's entry must be exactly its count, or
    # one the change did not raise, so that the move creates no slack a later change could spend.
    moved = set()
    if base_counts is not None and sum(now.values()) <= sum(base_counts.values()):
        kept = base_baseline or {}
        moved = {
            m
            for m, count in now.items()
            if count > base_counts.get(m, 0) and (baseline.get(m) == count or baseline.get(m, 0) <= kept.get(m, -1))
        }
    if base_counts is not None:
        for module, count in now.items():
            was = base_counts.get(module, 0)
            if count > was and module not in moved:
                problems.append(
                    f"{module} gained {count - was} comment lines against {base_name} ({count}, {base_name} {was}): "
                    "the change may not add comment lines"
                )
    if base_baseline is not None:
        for module, value in base_baseline.items():
            cur = baseline.get(module)
            if cur is not None and cur > value and module not in moved:
                problems.append(
                    f"baseline raised for {module}: {value} at {base_name}, {cur} here (the baseline only goes down)"
                )
        for module in sorted(baseline.keys() - base_baseline.keys()):
            if module not in moved:
                problems.append(f"baseline gained {module} (the baseline only goes down)")
    shrunk = [m for m, v in baseline.items() if now.get(m, 0) < v]
    notes = []
    if moved:
        notes.append(
            f"commentRatchet: {', '.join(sorted(moved))} took in lines other modules lost (the total did not grow "
            f"against {base_name}): a move, not a gain."
        )
    if shrunk:
        notes.append(
            f"commentRatchet: {len(shrunk)} modules are under their baseline ({', '.join(shrunk)}); run "
            "./gradlew commentRatchetLower and commit config/comment-ratchet/baseline.txt to lock the gain in."
        )
    return problems, notes


def ratchet(baseline_path: str, root: str, rev) -> int:
    with open(baseline_path, encoding="utf-8") as f:
        baseline = parse_baseline(f.read())
    now = stats(root)
    base_counts = base_baseline = None
    if rev is not None:
        base_counts = stats_at(root, rev)
        rel = os.path.relpath(baseline_path, root).replace(os.sep, "/")
        text = file_at(root, rev, rel)
        if text is None:
            print(f"commentRatchet: no baseline at {rev}: the baseline comparison is skipped, the counts are compared.")
        else:
            base_baseline = parse_baseline(text)
    problems, notes = check(now, baseline, base_counts, base_baseline, rev)
    for note in notes:
        print(note)
    if problems:
        print("Comment ratchet (gkrost/universal-drive-core#1269):\n  " + "\n  ".join(problems))
        return 1
    against = "" if rev is None else f", none gained against {rev}"
    print(f"commentRatchet: {len(baseline)} baselined modules, none grew{against}.")
    return 0


def strip(src: str) -> str:
    parts = []  # (is_literal, text)
    for kind, i, j in segments(src):
        if kind == "literal":
            parts.append((True, src[i:j]))
        elif kind == "comment":
            parts.append((False, " "))
        else:
            parts.append((False, src[i:j]))
    out, code = [], []

    def flush():
        tokens, gap = [], None
        for ch in "".join(code):
            if ch.isspace():
                gap = "\n" if ch == "\n" or gap == "\n" else " "
            else:
                if gap is not None:
                    tokens.append(gap)
                    gap = None
                tokens.append(ch)
        if gap is not None:
            tokens.append(gap)
        out.append("".join(tokens))
        code.clear()

    for is_literal, text in parts:
        if is_literal:
            flush()
            out.append(text)
        else:
            code.append(text)
    flush()
    return "".join(out).strip()


def show(rev: str, path: str) -> str:
    return subprocess.run(["git", "show", f"{rev}:{path}"], capture_output=True, check=True).stdout.decode("utf-8")


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["--check"] and len(argv) in (3, 5) and (len(argv) == 3 or argv[3] == "--base"):
        try:
            return ratchet(argv[1], argv[2], argv[4] if len(argv) == 5 else None)
        except (RatchetError, OSError, UnicodeDecodeError) as e:
            print(f"commentRatchet: {e}", file=sys.stderr)
            return 2
    if len(argv) >= 3 and argv[0] == "--ref":
        rev, changed = argv[1], 0
        for path in argv[2:]:
            with open(path, encoding="utf-8") as f:
                same = strip(show(rev, path)) == strip(f.read())
            print(f"{'ok' if same else 'CODE CHANGED'}: {path}")
            changed += not same
        return 1 if changed else 0
    if len(argv) == 2 and argv[0] == "--stats":
        for module, count in stats(argv[1]).items():
            print(f"{module} {count}")
        return 0
    if len(argv) != 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    with open(argv[0], encoding="utf-8") as f:
        sys.stdout.write(strip(f.read()) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
