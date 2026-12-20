# Tracking engine: reaping emptied remote directories

`TrackingEngine.reapEmptyDirs` deletes remote directories that file deletions emptied. The engine tracks files only
(folders are skipped in enumeration), so a locally deleted folder propagates its file deletions but would leave an
empty remote directory behind.

## Candidates

The candidate set is the union of:

- the ancestor directories of every file deleted in this pass (the walk is root-exclusive, so the sync root is never
  a candidate), and
- the directories whose reap was deferred earlier (`TrackingSet.pendingReaps()`, the `pending_reap` table).

The persisted set is what makes reaping converge. The tracking row of a deleted file is removed the moment its
delete succeeds, so a directory skipped in the pass that emptied it would otherwise never reappear as a candidate.
Replaying the deferral each pass also gives an eventually-consistent provider time to settle.

Candidates are processed deepest first, so a nested empty tree collapses bottom-up in one pass: reaping `/a/b/c`
lets `/a/b` become empty and be reaped in the same pass.

## Per candidate

The engine lists the directory's children (`CloudProvider.listChildren`) and then:

- **Non-empty.** A surviving child exists. If a tracked file still lives under the directory, it is legitimately
  populated and is retired from the pending set. If no tracked descendant remains, the listing is treated as not yet
  consistent (a just-trashed file still shown) and the directory is persisted for a retry.
- **Empty.** The listing is confirmed against the provider's metadata (`observeRemote`) before it is read as
  "exists and is empty": some providers (localfs) answer an absent path with an empty list. A directory that is
  already gone is not ours to remove: its pending reap is cleared and nothing is reported as reaped. A directory that
  is really there is deleted; on success it leaves the pending set, on a provider error it is persisted for a retry.

## Safety

- **Empty-verify before delete.** Some providers (Internxt) trash a folder by cascading its whole subtree, so a
  delete on a non-empty directory would take untracked children with it. The engine never relies on the provider
  refusing a non-empty directory; the `listChildren` gate is the primary guard, and a wrong deletion is never issued.
  A `FolderNotEmptyException` from a provider that does refuse is a deferral, not a failure.
- **Best-effort.** A provider error on one directory is logged, persisted for retry and skipped; it never aborts the
  pass. A not-found error means the goal is met (trashed elsewhere, or an ancestor's reap cascaded), so a persisted
  retry is cleared rather than retried forever.
- **Dry run** reaps nothing and retries nothing.
