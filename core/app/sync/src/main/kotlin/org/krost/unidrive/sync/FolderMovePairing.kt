package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry

// Folder-move pairing for Reconciler.detectMoves.

// Rewrites or removes child actions carried by folder move [oldPrefix] -> [newPrefix]:
// re-aims deleted hydrated files to the new path (moves apply before deletes), drops carried creates/uploads/old downloads.
internal fun settleChildrenOfFolderMove(
    actions: MutableList<SyncAction>,
    oldPrefix: String,
    newPrefix: String,
    movedNames: Set<String>,
    entryByPath: Map<String, SyncEntry>,
    isAbsentLocally: (String) -> Boolean,
    settledCreates: MutableSet<String>? = null,
) {
    val iterator = actions.listIterator()
    while (iterator.hasNext()) {
        val action = iterator.next()
        when {
            action is SyncAction.DeleteRemote && action.path.startsWith(oldPrefix) -> {
                val newPath = newPrefix + action.path.removePrefix(oldPrefix)
                val deletedFile = entryByPath[action.path]?.let { !it.isFolder && it.isHydrated } == true
                if (deletedFile && isAbsentLocally(newPath)) {
                    iterator.set(SyncAction.DeleteRemote(newPath))
                } else {
                    iterator.remove()
                }
            }
            (action is SyncAction.Upload || action is SyncAction.CreateRemoteFolder) &&
                action.path.startsWith(newPrefix) && action.path.removePrefix(newPrefix) in movedNames -> {
                iterator.remove()
                if (action is SyncAction.CreateRemoteFolder) settledCreates?.add(action.path)
            }
            action is SyncAction.DownloadContent &&
                action.path.startsWith(oldPrefix) && action.path.removePrefix(oldPrefix) in movedNames -> iterator.remove()
        }
    }
}

internal class FolderMoveCandidate(val del: SyncAction.DeleteRemote, val score: Int, val movedNames: Set<String>)

// Candidates for [create]: same basename, folder row with remoteId, >= 1 shared child name, and old folder gone from disk.
internal fun folderMoveCandidates(
    create: SyncAction.CreateRemoteFolder,
    deletes: List<SyncAction.DeleteRemote>,
    actions: List<SyncAction>,
    entryByPath: Map<String, SyncEntry>,
    matchedFolderDeletes: Set<String>,
    isAbsentLocally: (String) -> Boolean,
): List<FolderMoveCandidate> {
    val newName = create.path.substringAfterLast("/")
    val createParentSegs = Reconciler.parentSegments(create.path)
    val newPrefix = create.path + "/"
    val newNames =
        actions
            .filter { (it is SyncAction.Upload || it is SyncAction.CreateRemoteFolder) && it.path.startsWith(newPrefix) }
            .mapTo(HashSet()) { it.path.removePrefix(newPrefix) }
    return deletes
        .asSequence()
        .filter { it.path !in matchedFolderDeletes }
        .filter { it.path.substringAfterLast("/") == newName }
        .mapNotNull { d ->
            val e = entryByPath[d.path] ?: return@mapNotNull null
            if (!e.isFolder || e.remoteId == null) return@mapNotNull null
            val oldPrefix = d.path + "/"
            val shared = newNames.filterTo(HashSet()) { (oldPrefix + it) in entryByPath }
            if (shared.isEmpty() || !isAbsentLocally(d.path)) return@mapNotNull null
            FolderMoveCandidate(d, Reconciler.commonPrefixSegments(Reconciler.parentSegments(d.path), createParentSegs), shared)
        }.toList()
}

// Pairs folder creates with deleted folders into MoveRemote and settles carried children; returns paired delete paths.
internal fun pairFolderMoves(
    actions: MutableList<SyncAction>,
    deletes: List<SyncAction.DeleteRemote>,
    entryByPath: Map<String, SyncEntry>,
    isAbsentLocally: (String) -> Boolean,
    // Canonical remote destination for a local create path (null = same path).
    remoteTargetOf: (String) -> String?,
): Set<String> {
    // Iterate creates and pick the matching delete with longest common parent-segment prefix.
    val folderCreates = actions.filterIsInstance<SyncAction.CreateRemoteFolder>()
    val matchedFolderDeletes = mutableSetOf<String>()
    val matchedFolderCreates = mutableSetOf<String>()
    val settledCreates = HashSet<String>()
    for (create in folderCreates) {
        if (create.path in matchedFolderCreates || create.path in settledCreates) continue

        val newPrefix = create.path + "/"
        val candidates = folderMoveCandidates(create, deletes, actions, entryByPath, matchedFolderDeletes, isAbsentLocally)
        if (candidates.isEmpty()) continue
        val maxScore = candidates.maxOf { it.score }
        // Refuse ambiguous matches when multiple candidates share basename but zero parent overlap.
        if (candidates.size > 1 && maxScore == 0) continue
        val best = candidates.first { it.score == maxScore }

        val del = best.del
        val entry = entryByPath[del.path]!!
        actions.add(
            SyncAction.MoveRemote(
                path = create.path,
                // fromPath stays real-local for DB ops and resolveLocal; remoteTarget holds the canonical destination.
                fromPath = del.path,
                remoteId = entry.remoteId!!,
                remoteTarget = remoteTargetOf(create.path),
            ),
        )
        actions.remove(del)
        actions.remove(create)
        settleChildrenOfFolderMove(actions, del.path + "/", newPrefix, best.movedNames, entryByPath, isAbsentLocally, settledCreates)
        matchedFolderDeletes.add(del.path)
        matchedFolderCreates.add(create.path)
    }
    return matchedFolderDeletes
}
