# Ignore files: discovery, layering and caching

**Status:** implemented for the mirror and the mount (`IgnoreTree` in `:app:engine-core`; `docs/user/ignore.md` is the user page). The epic #36 is closed: IG-6 (`unidrive ignore check`) is built (#1585, #1611), IG-5 (more IPC verbs beyond `ignore.explain`) was dropped.

`org.krost.unidrive.sync.ignore.IgnoreTree` puts together the ignore rules of one sync root. The pattern matcher
underneath (`IgnoreMatcher`) and its conformance with git are described in
`core/app/engine-core/src/main/kotlin/org/krost/unidrive/sync/ignore/DEVIATIONS.md`. This document fixes which rules apply to
a path and which one wins, and where the engine asks. The mount's upload path asks `IgnoreTree` (see "The upload
path" below), and so do the mirror's scan and plan ("The mirror" below).

## What ignoring means (owner decisions)

- An ignored path gets **no upload**. Nothing is deleted in the cloud, and a cloud item that becomes ignored stays
  visible (marked as ignored here). Ignore rules are never applied to remote listings.
- `.git` is excluded by default, and a rule overrides the default (`!.git`).
- `.gitignore` files are read only when the account opts in (`IgnoreSettings.honorGitignore`, off by default).
- An ignored file in a mount root stays where it is, across remounts and redeploys. It is a local-only item, never a
  "leftover". `IgnoreTree` only answers the question; every consumer that cleans up or moves local items must ask it.

## Precedence

Highest first. The first layer that has a matching rule decides; within that layer, the last matching rule decides.

| # | Layer | Source (`explain` reports) | Overridable |
|---|---|---|---|
| 1 | Operational rules: `/.unidrive-trash`, `/.unidrive-versions` (the engine's own folders, at the sync root only) | `operational` | No. Checked before everything else. |
| 2 | An unreadable or oversized rule file: everything below its directory is held back | that file, line 0 | Fixing the file |
| 3 | Rule files, the **deepest directory first**. In one directory `.unidrive.ignore` comes before `.gitignore` | the file (root-relative path) and line | By a deeper file |
| 4 | Account rules (`IgnoreSettings.accountRules`, git syntax, applied at the sync root) | `account` and line | By any rule file |
| 5 | Content defaults (`IgnoreDefaults.CONTENT`, git syntax) | `default` and line | By anything above |

A rule file applies to paths **below** its own directory, and its anchored patterns (`/x`, `a/b`) are relative to that
directory, as in git. Account rules and content defaults behave like a rule file at the sync root that loses to the
root's own files.

**The re-include limit (git's).** A path below an excluded directory is excluded, whatever a rule says about the path
itself. `explain` then reports the topmost excluded ancestor and its rule, like `git check-ignore -v`. Consequences:

- `!.git/config` alone does not bring back `.git/config`: `.git` stays excluded. `!.git` (or `!.git/`) re-includes
  the directory, and then its contents are no longer excluded.
- A rule file inside an excluded directory is never read: nothing it says could apply.
- A rule file is read even when a rule ignores the rule file itself (git does the same; the oracle pins it).

### The `.git` default, with the advertised overrides

| Rule | Where | Effect |
|---|---|---|
| (none) | | `.git` (directory, or the `.git` file of a worktree or submodule) is excluded at any depth |
| `!.git` or `!.git/` or `!**/.git` | the root `.unidrive.ignore` | every repository's `.git` is synchronised |
| `!.git` | `work/proj/.unidrive.ignore` | `work/proj/.git` and any repository below `work/proj` are synchronised, nothing else |
| `!.git/config` | anywhere | no effect: `.git` stays excluded |
| `!.unidrive-trash` | anywhere | no effect: operational |

Each line is a test in `IgnoreTreeTest`.

## Discovery

- For a path, the rule files of every ancestor directory are read, top-down, stopping at the first excluded
  directory. The walk API is `explainEntry(path, isDir)`: the verdict for one entry whose ancestors are known not to
  be excluded, which is what a scanner that does not descend into excluded directories asks. `explain(path)` answers
  for any path, ancestors included.
- Rule files are read through an `IgnoreFileSource`. `FileSystemIgnoreSource` reads the local file system. It never
  follows a symbolic link (git does not follow a symlinked `.gitignore` either), and it does not read a file whose real
  path is outside the root. A directory with the rule file's name is no rule file. The mount front-end needs a source
  of its own: reading a rule file through a cloud placeholder must not hydrate it.
- Limits: a rule file over `maxRuleFileBytes` (1 MiB by default) is not read.
- **Problems fail closed.** A rule file that exists but cannot be read (permissions, I/O error, over the limit) holds
  back everything below its directory: an ignore rule that is not applied could upload something the user meant to keep
  local, and holding back only delays uploads. A file that is not followed (a symbolic link, outside the root) counts
  as absent, as in git. Either way the problem is reported once per state of the file (`onProblem`), and again only
  after the file changed.
- Text is UTF-8 (a byte-order mark is skipped). Invalid patterns do not exist in git's syntax: a pattern git cannot
  use (an unterminated bracket, a trailing backslash) matches nothing, here as in git.

## Caching and invalidation

- A directory's rule files are **probed once per scan** (size and modification time, the stamp) and **parsed once per
  change of the stamp**. A directory without rule files costs one probe per file name per scan and no memory beyond its
  node.
- The layers below a directory (its "chain") are built once and shared by all its entries. A directory without rule
  files shares its parent's chain. When a rule file changes, the chains below it are rebuilt at their next use.
- `revalidate()` starts a new scan: every stamp is checked again at its next use. The local scan calls it once at the
  start. `invalidate(dir)` re-reads one directory's files even when the stamp is unchanged (an edit within the clock's
  resolution that keeps the size); a file watcher calls it for a changed rule file. `invalidateAll()` forgets
  everything.
- Removing a rule file makes its paths eligible again at the next scan. Nothing is deleted anywhere.
- Thread-safe: one tree per sync root, shared by the scanner and the upload path.

Benchmark (`IgnoreBenchmarkTest.oneMillionPathsThroughDiscoveryWithPruning`): one million entries of a synthetic
monorepo, with a root `.unidrive.ignore`, one `.unidrive.ignore` per project and the content defaults. The walk prunes
on `explainEntry`. The report gives the first scan, a second after `revalidate()` with nothing changed (no file parsed
again), a third after one project file changed (exactly one parsed again), and the same rules in one flat matcher as
the baseline.

- **The cache is capped** (`IgnoreSettings.maxCachedDirs`, 20,000 directories): past it the least recently used
  directories are forgotten, down to seven eighths of the cap, and probed and parsed again at their next use. A
  held-back directory is never forgotten, so the count `daemon.status` reports does not drift down.

## The upload path

`UploadIgnore` is the tree as the upload path asks it: with the engine's logical paths (`/a/b`), revalidated at most
every 5 s (so an edited, added or removed rule file applies without a restart), with case folding where the file
system folds case (Windows, macOS) and NFC names.

**The account's keys.** `honor_gitignore` (default off) and `ignore_rules` (git syntax, the account layer) in the
profile's section of `config.toml`.

**`exclude_patterns` stay as they are.** They keep their glob syntax and meaning (`Reconciler.matchesGlob`) and are
not translated: they are asked beside the ignore rules, and no rule file overrides them. Only the built-in default
list (`SyncConfig.DEFAULT_EXCLUDE_PATTERNS`) gives way to its git-syntax twin, the content defaults, where the ignore
rules are on: that is what makes `.git` overridable. A one-time `migrate` of a profile's patterns into `ignore_rules`,
with a dry run that shows the differences, is a later item.

**The mount** (`RemoteOperationGuard.isExcludedPath`, the keep-local rule): an ignored path is treated as an excluded
one, everywhere the mount asks.

- A write through the mount is accepted and kept in the cache, never uploaded; the reply and the events say
  `excluded`. `hydration.list` flags the row `excluded` (computed when listed, so a rule change shows at the next
  listing without rewriting rows). A cloud item below an ignored folder stays listed and downloads as before.
- A local-only ignored file is not a leftover: the start-up replay does not take it, the cache eviction never touches
  it (it has no cloud copy), `daemon.status` does not count it as pending, and it stays in place across restarts.
- A file the cloud already holds and that is edited while it is ignored keeps the cloud's version as its baseline: its
  cache copy is not evicted, and the edit uploads at the next start once the path is no longer ignored. Holding back
  only delays.
- Rule files are read from the hydration cache (`CacheIgnoreSource`). A rule file the cloud holds that the cache does
  not (never opened here) is downloaded on purpose when its folder is first asked about (`CloudRuleFiles`, owner
  decision), into a folder beside the cache (`ignoreRuleFilesRoot`), not into it: the rule file is not hydrated by it,
  and it is downloaded again only when its cloud copy changes. One larger than 1 MiB in the cloud is not downloaded,
  and one whose download fails is tried again after a minute: both hold the folder back (fail closed, with a WARN)
  until it is opened. The download is a transfer: it takes a permit of the transfer budget (unless the upload that
  asks already holds one) and asks the daemon's pause (archive#778). While paused nothing is downloaded and the folder stays
  held back; when the pause ends the rule files are probed again and the next question downloads it. The download
  blocks that question (at most 60 s, the wait for a permit included): fetched in the background, the first write in
  such a folder would be held back, and a held-back write is uploaded only at the next start. A rule file's cache copy
  is never evicted. A rule file written through the mount, or downloaded,
  applies to the next decision.
- A rule file only this computer has (never uploaded, often because it ignores itself, as a venv's own `.gitignore`
  does) is also kept outside the evictable cache (`LocalRuleFiles`, in `local/` below `ignoreRuleFilesRoot`): a copy is
  taken whenever its cache copy is probed with a new size or time, and dropped once its row is gone or the file reached
  the cloud. The daemon records the observed generation in state.db before replacing the backup and publishes the bytes
  with their stamp in one atomic replacement. After a cache wipe, the backup applies only if it matches the recorded
  generation. An interrupted or failed replacement cannot revive older exclusions. Without a current backup, the folder is held back (fail closed, with the held-back WARN, listed in
  `daemon.status`) until the file is written through the mount again. The start-up drop of pending rows whose file is
  gone keeps the row of a rule file the rules hold here: that row is what keeps its rules in force. The CLI's views of
  the pending uploads (`status --pending`, the `profile remove` / `logout` gate) and `get` / `ls` read the same copies
  (never writing them) and hold the same folders back.
- A rename of a synced file onto an ignored name is refused (`excluded`), as for an excluded name: it would take the
  file out of sync for good.

**The mirror** (`LocalScanner`, `Reconciler`; profile keys as for the mount): an ignored path is treated as an excluded
one, wherever the scan and the plan ask the `exclude_patterns`.

- The scan does not report it and does not walk an ignored folder; the plan holds no action for it: no upload, no
  download, no delete on either side, and the recovery loops (pending uploads, failed downloads) skip it. A synced file
  that becomes ignored stays where it is on both sides, and a cloud edit of it is not downloaded over the local copy
  (with "downloads as before", an edit of the local copy would be lost to the next cloud edit, as the scan no longer
  reports it). This is where the mirror differs from the mount, whose cloud items below an ignored folder stay listed.
- Rule files are read from the sync root, and the rules are probed again at the start of every pass, so a rule file
  edited, added or removed applies to the next pass. Removing one makes its paths eligible again; nothing is deleted.
- A rule file the cloud holds that is not downloaded yet (its row waits for its download, or this pass's listing
  reports it and there is no local file) is downloaded once the pass's listing is in, before its scan and its plan,
  so its rules apply in that pass, as on the mount. It is the download the plan would make, made earlier: into the
  sync root, the row recorded as hydrated with the cloud's hash, so the plan has nothing left to do for it. It is
  not downloaded early in a dry run, a refresh, an upload-only pass, while transfers are paused, when it is larger than
  1 MiB or of no known size in the cloud, when a local file is in its place, or when the rules above its folder ignore
  that folder; one whose download fails or does not match the cloud's hash is not kept. Each of these holds its folder
  back for that pass, as before: the rule file itself is not held back by its own folder, the pass downloads it, and
  the next pass applies it. An unreadable or oversized local rule file holds its folder back the same way, and is
  itself synced like any file.
- An upload-only pass never downloads a rule file, so there the one in the sync root applies, also while its row
  waits for newer cloud content: the local side leads. A file that only the cloud's newer rules exclude is uploaded.
  The pass warns once per rule file that it applies an older version, and `ignore check` says it on stderr.
  A rule file that is not here, or is here as a stub (empty or all zeros), still holds its folder back.

**Never silent.** A held-back folder is logged as a WARN (at most once per rule file every 15 minutes), counted in
`daemon.status` (`ignore.held_back`), and `ignore.explain` names its rule file and the reason.

**`ignore.explain`** (a read verb; fixture `ipc-contract/ignore.explain.ndjson`) answers why a path is or is not
uploaded, from the daemon's own rules: the deciding layer, rule file, line and pattern, the path it matched, the reason
of a held-back folder, and the first matching `exclude_patterns` entry. An IPC verb rather than a CLI command: the
answer must be the one the upload path acts on, from the same rule files read at the same moment, and a front-end
needs it while the daemon runs. A mirror daemon answers it from the rules its scan and plan ask.

**Many paths at once** (gkrost/unidrive-cli#445; `contract_level` 2; `daemon.status` lists `ignore.explain_batch` where the verb is
answered). A front-end that marks excluded files in its own view, or decides which local files to adopt, asks for the
verdicts of a whole folder instead of copying the patterns and the matcher: `{"verb":"ignore.explain","paths":["/a",
{"path":"/b","is_dir":true},...]}` (a string is a file, an object carries `is_dir` as the single form does). The reply
`{"ok":true,"results":[...]}` answers each path in request order with the object the single form answers, without
`ok`; a path the single form would refuse answers `{"path":<as sent>,"error":"invalid_path"|"invalid_is_dir"|
"missing_path"}` in its place, and the rest are answered. At most 1,000 paths per request: more answers
`{"ok":false,"error":"too_many_paths","max":1000}` (the request line itself is capped at 64 KiB). `paths` that is
not an array answers `invalid_paths`; with `paths` present the top-level `path` and `is_dir` are not read. The one
matcher stays in the engine, so a client never drifts from the rules the upload path applies. An engine without the
capability reads `path` only and answers `missing_path` to a batch.

## Not decided here

- Live reload by a file watcher, a rules snapshot for clients and the `unidrive ignore check` command are later
  items of the ignore epic.
