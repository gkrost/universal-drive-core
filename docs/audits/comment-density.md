# Comment density in the engine

Measured on `main` at 27091eb9, Kotlin under `core/`, build output excluded. Comment lines are lines that are only a comment (`//`, `/* */`, KDoc); trailing comments are not counted.

## Figures

| | Code lines | Comment lines | Comments per code line |
|---|---|---|---|
| `src/main` | 91,954 | 33,948 | 0.37 |
| `src/test` | 226,333 | 20,452 | 0.09 |

Main code has one comment line for every 2.7 lines of code. The test code is lean; the problem is in `src/main`.

| Module (`src/main`) | Code | Comments | Ratio |
|---|---|---|---|
| app/core | 6,517 | 3,949 | 0.61 |
| app/sync-tracking | 1,420 | 790 | 0.56 |
| app/hydration | 9,326 | 4,653 | 0.50 |
| app/xtra | 1,781 | 712 | 0.40 |
| app/engine-core | 15,065 | 5,867 | 0.39 |
| app/sync | 13,964 | 5,485 | 0.39 |
| providers/internxt | 10,275 | 3,798 | 0.37 |
| app/cli | 23,900 | 6,436 | 0.27 |
| providers/onedrive | 5,032 | 1,270 | 0.25 |
| providers/s3, dropbox, localfs | 4,276 | 839 | 0.20 |

The comment lines split into 9,579 blocks:
- **Issue references:** 34% of the blocks cite an issue (`#NNN`, `gkrost/unidrive-cli#NNN`, `archive#NNN`, `UD-NNN`), with about 5,400 references in total.
- **History:** 12% narrate it ("no longer", "an older unidrive", "previously").
- **Long blocks:** 26% of the blocks are 5 lines or longer, and they hold 65% of all comment lines. The median block is 2 lines, the 90th percentile 8, and the longest 253.
- **Private members:** 2,782 blocks sit directly above a `private` or `internal` declaration.

Largest single blocks, all KDoc that is really a spec:
- `HydrationIpcHandler.kt`: 253 lines, the whole IPC wire protocol. This duplicates `docs/dev/specs/ipc-write-protocol.md`, so the two can drift.
- `ScanContext.kt`: 77 lines.
- `NotificationsClient.kt`: 63 lines.
- `http/HttpRetryBudget.kt`, `InFlightDedup.kt`, `UploadTimeoutPolicy.kt`, `HtmlBodySniffGuard.kt`: 48 to 60 lines each.

## What the comments are

A random sample of 14 blocks, with the full list of the long blocks, shows five kinds:

1. **External facts the code cannot show.** These are worth keeping. Examples: a server deletes by uuid without checking that the item is still in the trash; a crash window between `finishUpload` and `createFile`; a 410 that means the delta token expired. Neither a reader nor an LLM can derive these from the code.
2. **Invariants with their reason.** Keep them, but in one or two lines. For example, `Reconciler.adoptableAsSameFile` explains in 6 lines why "cannot tell" adopts the file. The rule plus its reason fit in two.
3. **History and changelog in the code.** These go. Examples: "#1082: … a poll no longer rewrites it every minute", "an older unidrive kept it in sync_state", "written before archive#1203". `git log` and `git blame` already hold this, and it goes stale with the next change.
4. **Restating the code.** These go. Examples: `/** The writer's own first steps (…). */` above `beforeLoop()`, and `/** Purges what the options name … */` above `purgeRemote()`. A good name already says this.
5. **Specs and protocol prose in KDoc.** Move these to `docs/dev/specs/` and leave a one-line pointer. The 253-line `HydrationIpcHandler` block is the largest case.

The issue-number prefix (`gkrost/unidrive-cli#NNN:`) on kinds 1 and 2 is mostly noise in the code. Keep it only where the issue holds evidence the comment relies on, such as a probe or a measurement. After a cleanup, `git blame` on a kept line points at the cleanup commit, not at the one that named the issue; `git log -S'<phrase>'` still finds the origin, and each cleanup PR lists the issue numbers it removed, per file.

## Does an LLM need them?

Mostly not. A current model reads the code, the tests and `git log` faster than prose, and long comments cost context on every read. Some agent edits in this repo even had to keep comments in step with code they had just changed. Only kinds 1 and 2 add something the code cannot carry, and those are a minority. The comment growth comes largely from agent-written code: the prompts ask for reasons and issue numbers, and the agents put both into the code instead of the commit message.

## Policy

The repository carries no agent instruction file (those stay local, by decision); this section is the policy to copy into one.

Code says what it does through its names, types and tests. A comment carries only what the code cannot:

- **An external fact:** how a server, an OS or a file system behaves (a quirk, a crash window, an undocumented answer).
- **A non-obvious invariant or a deliberate oddity:** the rule and its reason, in one or two lines. A high-stakes invariant names the test that enforces it.
- **The contract of a public API**, in a short KDoc, when the name and the types do not already say it.

Not in code comments:

- **Issue numbers, dates, owner decisions and history** ("was", "no longer", "since #123"). They belong in the commit message and the PR. Name an issue only where it holds evidence the comment relies on.
- **Restating the code** in words.
- **Specs, wire formats and design prose.** These go in `docs/dev/specs/`; the code gets a one-line pointer.
- **KDoc on private functions and properties**, unless one of the cases above applies; then a short `//` line.

## Guards

- **detekt:** `comments: CommentOverPrivateFunction` and `CommentOverPrivateProperty` (detekt 1.23.8 names) report KDoc on private members in main code. They see that form only: not `//`, and none of the other "not in code" points. They run in `./gradlew detekt`, which neither `check` nor CI runs. The module baselines accept the 413 existing findings. A baseline entry pins the member's signature, and for a property its comment text and initializer too, so changing such a member needs `<module>:detektBaseline` and a look at the regenerated diff for new `CommentOverPrivate` lines.
- **The comment ratchet** (`commentRatchet`, part of `check` and of CI) covers every form of comment, per module. It counts the main-source lines a `//` or `/* */` comment touches (`scripts/dev/strip-kotlin-comments.py --stats core`) and fails when a module is above `core/config/comment-ratchet/baseline.txt`, or has comments and no entry. CI also runs it with `-PcommentRatchetBase` (the commit the PR merges into), so a PR that adds comment lines to a module fails even when the module is under its baseline, and so does a PR that raises or adds a baseline value (the `baseline-raise` label skips it, as for the size ratchet). A move is not a gain, in either ratchet: a module that took in lines other modules lost passes when the total did not grow and its entry is its count or one the change did not raise, and a size entry that reappears under another module path at no more than its old value passes too. Locally, pass `-PcommentRatchetBase=$(git merge-base HEAD origin/main)`. When a PR removes comments, `./gradlew commentRatchetLower` lowers the baseline; `commentRatchetRecord` adds a new module. It needs `python3` (or `python`) on the PATH.

## Cleanup

Module by module, tracked in #1269, each a comment-only change:

- **History:** drop the changelog narration.
- **Restatements:** drop comments that repeat the code.
- **Rationale:** condense it to one or two lines.
- **Specs:** move them to `docs/dev/specs/` (`HydrationIpcHandler` first; check it against `ipc-write-protocol.md`).

`scripts/dev/strip-kotlin-comments.py --ref origin/main <files...>` must answer `ok` for every touched file: the code with comments removed, literals verbatim and line breaks between tokens kept, is identical. Its cases are in `scripts/dev/test_strip_kotlin_comments.py`. Where a cleaned file is in `core/config/size-ratchet/baseline.txt`, `./gradlew sizeRatchetLower` lowers its entry.

Keep kind 1 and the risk-register pointers: a comment that names the test enforcing a high-stakes invariant stays. The `app/core` pilot (#1262) took that module from 3,949 to 2,487 comment lines.
