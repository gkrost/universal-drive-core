package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory

/**
 * Re-plans a remote delete, rename, or folder create that failed after the cursor moved.
 * Called after upload and download recovery and before move pairing, so the old name is not uploaded.
 */
internal class UnappliedRemoteChanges(
    private val db: StateDatabase,
    private val excludePatterns: List<String>,
    private val isIgnored: (String, Boolean) -> Boolean,
    private val policyFor: (String) -> ConflictPolicy,
    // True only when a path is provably absent on disk (dangling symlinks count as present), the
    // reconciler's own absence test.
    private val isAbsentLocally: (String) -> Boolean,
) {
    private val log = LoggerFactory.getLogger(UnappliedRemoteChanges::class.java)

    // #1323 row 3: the profile's max_pending_attempts, the total attempts a change gets with its first one counted.
    internal var maxPendingAttempts: Int = PendingLocal.MAX_ATTEMPTS
    internal var isUnfinished: (SyncEntry) -> Boolean = { false }

    fun replan(
        actions: MutableList<SyncAction>,
        remoteChanges: Map<String, CloudItem>,
        syncPaths: List<String>,
        remoteToLocal: (String) -> String,
        contentChanged: (CloudItem, SyncEntry) -> Boolean,
        remoteTargetOf: (String) -> String?,
    ) {
        val marked = db.pendingLocalMarks()
        if (marked.isEmpty()) return
        val aliveById = HashMap<String, CloudItem>()
        val deletedIds = HashSet<String>()
        // The local paths an alive item of this delivery occupies: a delete mark never applies to a path a newer item took.
        val aliveByLocalPath = HashMap<String, CloudItem>()
        for ((key, item) in remoteChanges) {
            if (item.deleted) {
                if (item.id.isNotEmpty()) deletedIds.add(item.id)
                continue
            }
            aliveById.putIfAbsent(item.id, item)
            aliveByLocalPath.putIfAbsent(remoteToLocal(key), item)
        }
        val occupied = aliveByLocalPath.keys
        for ((entry, mark) in marked) {
            if (PendingLocal.isPlanned(mark) || isUnfinished(entry) || skip(entry, syncPaths)) continue
            if (PendingLocal.attempts(mark) >= maxPendingAttempts) {
                recoverExhausted(actions, entry, mark)
                continue
            }
            when {
                PendingLocal.placeOf(mark) == null && PendingLocal.isDelete(mark) -> replanDelete(actions, aliveById, occupied, entry, remoteTargetOf)
                PendingLocal.base(mark) == PendingLocal.MKDIR -> owedFolder(entry, aliveById, aliveByLocalPath, deletedIds)?.let { replanFolder(actions, entry, it) }
                else -> PendingLocal.moveFrom(mark)?.let { replanMove(actions, aliveById, entry, it, remoteToLocal, contentChanged) }
            }
        }
    }

    private fun owedFolder(
        entry: SyncEntry,
        aliveById: Map<String, CloudItem>,
        aliveByLocalPath: Map<String, CloudItem>,
        deletedIds: Set<String>,
    ): CloudItem? {
        val item = aliveByLocalPath[entry.path] ?: aliveById[entry.remoteId] ?: return rowItem(entry).takeUnless { it.id in deletedIds }
        val here = aliveByLocalPath[entry.path] != null || item.path == entry.remotePath
        return item.takeIf { here && it.isFolder }
    }

    private fun recoverExhausted(
        actions: MutableList<SyncAction>,
        entry: SyncEntry,
        mark: String,
    ) {
        // An exhausted move leaves the row hydrated (archive#595) at its new path with no local bytes: the scan reads a user
        // delete, and its DeleteRemote addresses the renamed item. So the item is fetched to the row's path, or created there
        // (a folder); the folder-delete guard sees that action. The mark is cleared where the recovery lands (applyDownload,
        // applyCreatePlaceholder), so a pass that does not run it (a refresh) still knows that this is no delete.
        val fromPath = PendingLocal.moveFrom(mark)
        if (fromPath != null && isAbsentLocally(fromPath) && isAbsentLocally(entry.path)) {
            actions.removeAll { it is SyncAction.DeleteRemote && it.path == entry.path }
            if (entry.isFolder) {
                if (!folderRetryPlanned(actions, entry.path)) {
                    actions.add(SyncAction.CreatePlaceholder(entry.path, rowItem(entry), shouldHydrate = false))
                }
            } else if (!entry.downloadQuarantined) {
                actions.removeAll { it is SyncAction.DownloadContent && it.path == entry.path }
                actions.add(SyncAction.DownloadContent(entry.path, rowItem(entry)))
            }
            LogPath.warn(
                log, "The move of {} to {} failed {} times; fetching the renamed item instead",
                LogPath.hashed(fromPath),
                LogPath.hashed(entry.path),
                PendingLocal.attempts(mark),
            )
        } else {
            LogPath.warn(log, "Giving up on the unapplied remote change of {}: it failed {} times", LogPath.hashed(entry.path), PendingLocal.attempts(mark))
        }
    }

    private fun replanDelete(
        actions: MutableList<SyncAction>,
        aliveById: Map<String, CloudItem>,
        occupied: Set<String>,
        entry: SyncEntry,
        remoteTargetOf: (String) -> String?,
    ) {
        val id = entry.remoteId
        // The item came back (same id): the mark no longer describes the cloud. If another one took its path, the merge needs the mark to know this one is gone.
        if (id != null && id in aliveById) return db.clearDeleteMark(entry.path)
        if (entry.path in occupied) return
        if (deleteOrConflictPlanned(actions, entry.path)) return
        // A file edited since the failed delete is not the file the cloud deleted. Treated as the delete-vs-edit
        // conflict a delivered tombstone would have been. The mark stays until the conflict is settled.
        if (!entry.isFolder && actions.any { it is SyncAction.Upload && it.path == entry.path }) {
            actions.removeAll { it.path == entry.path }
            actions.add(
                SyncAction.Conflict(
                    entry.path,
                    ChangeState.MODIFIED,
                    ChangeState.DELETED,
                    rowItem(entry).copy(deleted = true),
                    policyFor(entry.path),
                ),
            )
            return
        }
        // The children of a retried folder tombstone were not themselves tombstoned, so the scan plans
        // them as uploads of the ids the folder delete removed. Those ids replace the deleted items.
        // Drop them: the upload is a new item, after this pass recreates the folder.
        if (entry.isFolder) {
            val prefix = entry.path.trimEnd('/') + "/"
            val surviving = ArrayList<String>()
            for (i in actions.indices) {
                val upload = actions[i] as? SyncAction.Upload ?: continue
                if (upload.remoteId != null && upload.path.startsWith(prefix)) {
                    actions[i] = upload.copy(remoteId = null)
                    surviving.add(upload.path)
                }
            }
            planDeletedFolders(actions, entry.path, surviving, remoteTargetOf)
        }
        actions.removeAll { it.path == entry.path && it !is SyncAction.DeleteLocal }
        actions.add(SyncAction.DeleteLocal(entry.path))
        log.debug("Retrying an unapplied remote delete of {}", entry.path)
    }

    // The folders between a deleted folder and a surviving upload below it are created again, parent first. The scan
    // saw their rows as existing, so nothing else plans them, and the upload would have no parent in the cloud.
    private fun planDeletedFolders(
        actions: MutableList<SyncAction>,
        root: String,
        uploads: List<String>,
        remoteTargetOf: (String) -> String?,
    ) {
        val prefix = root.trimEnd('/') + "/"
        val folders = java.util.TreeSet<String>(compareBy<String> { it.count { c -> c == '/' } }.thenBy { it })
        for (upload in uploads) {
            val parts = upload.removePrefix("/").split('/')
            for (i in 1 until parts.size) {
                val folder = "/" + parts.take(i).joinToString("/")
                if (folder == root || folder.startsWith(prefix)) folders.add(folder)
            }
        }
        val planned = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().mapTo(HashSet()) { it.path }
        for (folder in folders) {
            if (folder in planned) continue
            actions.add(SyncAction.CreateRemoteFolder(folder, remoteTarget = remoteTargetOf(folder)))
        }
    }

    private fun replanFolder(
        actions: MutableList<SyncAction>,
        entry: SyncEntry,
        item: CloudItem,
    ) {
        if (!entry.isFolder) return
        if (folderRetryPlanned(actions, entry.path)) return
        actions.removeAll { it is SyncAction.DeleteRemote && it.path == entry.path }
        actions.add(SyncAction.CreatePlaceholder(entry.path, item, shouldHydrate = false))
        log.debug("Retrying an unapplied remote folder create of {}", entry.path)
    }

    private fun replanMove(
        actions: MutableList<SyncAction>,
        aliveById: Map<String, CloudItem>,
        entry: SyncEntry,
        fromPath: String,
        remoteToLocal: (String) -> String,
        contentChanged: (CloudItem, SyncEntry) -> Boolean,
    ) {
        val id = entry.remoteId ?: return
        if (fromPath.isEmpty()) return
        val delivered = aliveById[id]
        val to = if (delivered != null) remoteToLocal(delivered.path) else entry.path
        if (to == fromPath) {
            db.clearPendingLocal(entry.path)
            return
        }
        actions.removeAll { undoesPendingMove(it, fromPath, entry.path, to) }
        if (!sameMovePlanned(actions, fromPath, to)) {
            actions.add(SyncAction.MoveLocal(path = to, fromPath = fromPath, remoteItem = delivered ?: rowItem(entry)))
        }
        if (delivered != null && contentChanged(delivered, entry)) {
            actions.add(SyncAction.DownloadContent(to, delivered))
        }
        log.debug("Retrying an unapplied remote move {} -> {}", fromPath, to)
    }

    fun skip(
        entry: SyncEntry,
        syncPaths: List<String>,
    ): Boolean {
        if (!SyncScope.contains(entry.path, syncPaths)) return true
        return isLeftOut(entry)
    }

    fun isLeftOut(entry: SyncEntry): Boolean = excludePatterns.any { Reconciler.matchesGlob(entry.path, it) } || isIgnored(entry.path, entry.isFolder)

    private fun deleteOrConflictPlanned(
        actions: List<SyncAction>,
        path: String,
    ): Boolean {
        for (action in actions) {
            if (action.path != path) continue
            if (action is SyncAction.DeleteLocal || action is SyncAction.Conflict) return true
        }
        return false
    }

    private fun folderRetryPlanned(
        actions: List<SyncAction>,
        path: String,
    ): Boolean {
        for (action in actions) {
            if (action.path != path) continue
            when (action) {
                is SyncAction.CreatePlaceholder, is SyncAction.DeleteLocal, is SyncAction.MoveLocal, is SyncAction.RemoveEntry -> return true
                else -> {}
            }
        }
        return false
    }

    private fun sameMovePlanned(
        actions: List<SyncAction>,
        fromPath: String,
        toPath: String,
    ): Boolean {
        for (action in actions) {
            if (action is SyncAction.MoveLocal && action.fromPath == fromPath && action.path == toPath) return true
        }
        return false
    }

    private fun undoesPendingMove(
        action: SyncAction,
        fromPath: String,
        rowPath: String,
        toPath: String,
    ): Boolean =
        when (action) {
            is SyncAction.Upload -> action.path == fromPath
            is SyncAction.CreateRemoteFolder -> action.path == fromPath
            is SyncAction.DeleteLocal -> action.path == fromPath
            is SyncAction.RemoveEntry -> action.path == fromPath
            is SyncAction.DeleteRemote -> action.path == rowPath || action.path == toPath
            is SyncAction.Conflict -> action.path == fromPath || action.path == toPath
            is SyncAction.CreatePlaceholder -> action.path == fromPath || action.path == toPath
            is SyncAction.DownloadContent -> action.path == toPath
            is SyncAction.MoveRemote -> action.path == fromPath || action.fromPath == rowPath || action.fromPath == toPath
            else -> false
        }

    fun rowItem(entry: SyncEntry): CloudItem =
        CloudItem(
            id = entry.remoteId ?: "",
            name = entry.path.substringAfterLast('/'),
            path = entry.remotePath ?: entry.path,
            size = entry.remoteSize,
            isFolder = entry.isFolder,
            modified = entry.remoteModified,
            created = null,
            hash = entry.remoteHash,
            mimeType = null,
            version = entry.remoteVersion,
            contentId = entry.remoteContentId,
        )
}
