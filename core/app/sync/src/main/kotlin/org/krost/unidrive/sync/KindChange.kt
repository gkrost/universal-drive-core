package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import java.io.IOException
import java.nio.file.DirectoryIteratorException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path

// gkrost/unidrive-cli#723: the scan reports NEW for a path whose tracked row is of the other kind (a file replaced by a
// folder, a folder by a file) and keeps the row. The create [action] the reconciler resolved for it carries no remote id;
// the old item goes through a delete of its own first, which the provider's name check needs before the new one is made.
internal fun withDeleteOfOtherKind(
    action: SyncAction,
    localState: ChangeState,
    remoteState: ChangeState,
    entry: SyncEntry?,
    isDirectoryOnDisk: () -> Boolean,
): List<SyncAction> {
    val tracked = entry?.takeIf { localState == ChangeState.NEW && remoteState == ChangeState.UNCHANGED && it.remoteId != null }
    return if (tracked != null && tracked.isFolder != isDirectoryOnDisk()) listOf(SyncAction.DeleteRemote(action.path), action) else listOf(action)
}

// A tombstone paired with the row at its path by path alone says nothing about that row when the ids differ: the row
// tracks another item (the winner of a name a twin shares, kept under its own id), and the tombstone is the twin's. The
// gather re-keys a twin's tombstone to the twin's decorated key at scan-end, where it meets its own row. An id-less
// tombstone (some providers send none; Dropbox always) is paired by path, as ever, and so is a row with no usable remote id
// (null or empty: nothing to compare the tombstone's id against). Applies in both modes (the streaming resolvePaths and
// the buffered reconcile): the tombstone of the old id of an item the provider replaced under a new id is no delete of
// the replacement either. Tombstones the engine synthesizes from a row carry that row's id and still pair with it.
internal fun isTombstoneOfOtherItem(
    item: CloudItem,
    entry: SyncEntry?,
): Boolean = item.deleted && item.id.isNotEmpty() && entry?.remoteId?.let { it.isNotEmpty() && it != item.id } == true

internal fun StateDatabase.owedFolders(): Set<String> = pendingLocalMarks().filter { (_, mark) -> PendingLocal.base(mark) == PendingLocal.MKDIR }.mapTo(HashSet()) { (row, _) -> row.path }

/** #1793: the cloud has an item of the other kind at the path of [row], and it was never here. What is on disk is what the old item left, or the user's. */
internal fun isOwedOtherKind(
    row: SyncEntry?,
    isDirectoryOnDisk: Boolean,
    owedFolders: Set<String>,
): Boolean =
    when {
        row?.remoteId == null || row.isFolder == isDirectoryOnDisk -> false
        row.isFolder -> row.path in owedFolders
        else -> !hasBytes(row)
    }

/** #1823: with ids that are paths, the new item of the other kind has the id of the old one. */
internal fun isTurned(
    row: SyncEntry,
    delivered: Map<String, CloudItem>,
): Boolean = delivered[row.remotePath ?: row.path].let { it != null && !it.deleted && it.id == row.remoteId && it.isFolder != row.isFolder }

internal fun StateDatabase.oweOtherKind(old: SyncEntry) {
    clearPendingLocal(old.path)
    if (!old.isFolder) setPendingLocal(old.path, PendingLocal.untried(PendingLocal.MKDIR))
}

internal fun StateDatabase.awaitsFileAt(path: String): Boolean = getEntry(path)?.let { it.remoteId != null && !it.isFolder && !hasBytes(it) } == true

internal fun StateDatabase.folderInTheWay(
    path: String,
    localPath: Path,
): String? {
    if (!Files.isDirectory(localPath, NOFOLLOW_LINKS)) return null
    val holds = holdsSomething(localPath)
    val folder = if (holds == null) "a folder that cannot be read" else if (holds) "a folder that is not empty" else "an empty folder that is not known to be the old one"
    val until = if (holds == true && ReplacedFiles(this).read().any { it.isFolder && it.at == path }) "empty" else "removed"
    return "$path is a file in the cloud now, but here it is still $folder. Nothing in it is synced. The file arrives once the folder is $until, moved away or renamed."
}

private fun holdsSomething(folder: Path): Boolean? =
    try {
        Files.newDirectoryStream(folder).use { it.iterator().hasNext() }
    } catch (_: IOException) {
        null
    } catch (_: DirectoryIteratorException) {
        null
    }

/** The cloud has a file at a path and something is to happen below it: nothing is sent there, and what a partial listing shows there waits. */
internal fun StateDatabase.withoutActionsBelowFiles(plan: List<SyncAction>): List<SyncAction> {
    val files = HashMap<String, SyncEntry?>()

    fun fileAt(path: String) = files.getOrPut(path) { getEntry(path)?.takeIf { it.remoteId != null && !it.isFolder } }
    return plan.filter { action ->
        val arrives = action is SyncAction.DownloadContent || action is SyncAction.CreatePlaceholder
        val isDelete = action is SyncAction.DeleteLocal || action is SyncAction.RemoveEntry
        isDelete || ancestors(action.path).mapNotNull(::fileAt).none { arrives || !hasBytes(it) }
    }
}
