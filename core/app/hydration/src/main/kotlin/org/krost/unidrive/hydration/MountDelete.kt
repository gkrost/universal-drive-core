package org.krost.unidrive.hydration

import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeleteRequest
import org.krost.unidrive.TypedDeleteProvider
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant

/**
 * The mount's remote delete ([MountEngine.deleteRemote]) and the folder guard in front of it. [neverOnDrive]: a folder
 * row without a cloud id was refused by name or excluded. [folders]: when a folder was last listed whole, and the row
 * of an unobserved child.
 */
internal class MountDelete(
    private val provider: CloudProvider,
    private val db: StateDatabase,
    private val log: Logger,
    private val remotePathOf: (String, SyncEntry?) -> String,
    private val neverOnDrive: (String) -> Boolean,
    private val folders: LiveFolderList,
) {
    // One window of deletes goes to CloudProvider.deleteMany where the provider has a batch.
    private val window = if (Capability.BatchDelete in provider.capabilities()) DeleteCoalescer(provider::deleteMany) else null

    /**
     * After the NFC upload of [path] landed over the name the cloud held as [oldRemote] (item [previousId]): on a drive
     * that addresses by path the decomposed object remains and is deleted (to the trash where there is one). Only if the
     * row now holds another item and the old name still is [previousId]. A failure is only logged.
     */
    @Suppress("TooGenericExceptionCaught") // any failure of the delete is logged, never raised
    suspend fun deleteStaleSpelling(
        oldRemote: String,
        previousId: String,
        path: String,
    ): Boolean {
        val current = db.getEntry(path)?.remoteId
        if (current == null || current == previousId) return false
        return try {
            val old = provider.getMetadata(oldRemote)
            if (old.id != previousId || old.isFolder || old.deleted) return false
            provider.delete(oldRemote)
            LogPath.info(log, "#948: the decomposed object of {} is deleted after its NFC upload landed", LogPath.hashed(path))
            true
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("#948: the decomposed object of {} could not be deleted after its NFC upload landed: {}", LogPath.of(path), e.javaClass.simpleName)
            log.debug("#948: the decomposed object of {} could not be deleted after its NFC upload landed: {}", path, e.javaClass.simpleName)
            false
        }
    }

    /**
     * Deletes [path] in the cloud, then tombstones its rows. An already-gone item (a typed not-found, never free text
     * in an error body) counts as deleted; every other failure is rethrown and state.db stays as it was.
     */
    @Suppress("TooGenericExceptionCaught") // any failure is classified: already gone, or rethrown unchanged
    suspend fun deleteRemote(
        path: String,
        permanent: Boolean = false,
        // For a folder: rows below that the caller did not vet (made or written while the delete ran) stay alive; their
        // paths are returned.
        keepBelow: ((SyncEntry) -> Boolean)? = null,
        onFileDeleted: (suspend () -> Unit)? = null,
    ): Set<String> {
        // Read before the delete: a tombstoned row no longer answers.
        val entryBefore = db.getEntry(path)
        // Refused by name, under such a folder, or excluded: never created in the cloud, so the delete is local (a lookup
        // by name could reach a similar sibling).
        val neverOnDrive =
            entryBefore != null && entryBefore.remoteId == null && entryBefore.isFolder &&
                neverOnDrive(path)
        if (!neverOnDrive) {
            // By id where the row has one: a lookup by path could reach a twin, unrecoverably for a permanent delete.
            val remoteId = entryBefore?.remoteId
            val remotePath = remotePathOf(path, entryBefore)
            val fileWindow = window?.takeIf { !permanent && entryBefore?.isFolder == false }
            if (remoteId != null && fileWindow != null) {
                fileWindow.delete(DeleteRequest(remoteId, remotePath, isFolder = false)) { error ->
                    if (error != null && !isAlreadyGone(error)) throw error
                    finishFileDelete(path, onFileDeleted)
                }
                return emptySet()
            }
            // Directly after its guard, so file batches cannot age the snapshot.
            if (entryBefore?.isFolder == true) checkFolderDeleteSnapshot(entryBefore)
            try {
                when {
                    permanent && remoteId != null -> provider.deletePermanentlyById(remoteId, remotePath).orPermanentRefusal()
                    permanent -> provider.deletePermanently(remotePath).orPermanentRefusal()
                    remoteId != null && provider is TypedDeleteProvider -> provider.deleteById(remoteId, remotePath, entryBefore.isFolder)
                    remoteId != null -> provider.deleteById(remoteId, remotePath)
                    else -> provider.delete(remotePath)
                }
            } catch (e: Exception) {
                if (isAlreadyGone(e)) {
                    // Remote is already gone; fall through to markDeleted below.
                } else {
                    throw e
                }
            }
        }
        if (entryBefore?.isFolder != true) {
            finishFileDelete(path, onFileDeleted)
            return emptySet()
        }
        // One transaction: no row is written below between reading the kept rows and the tombstones.
        return db.batch {
            val kept = keepBelow?.let { keep -> db.getEntriesByPrefix(path.trimEnd('/') + "/").filter(keep) }.orEmpty()
            db.markDeleted(path, mountDelete = true)
            // All rows below go with the folder, or a fresh mount plans their re-download. Kept rows are left out rather
            // than tombstoned and rewritten, which would lose their keys and marks.
            val keptPaths = kept.mapTo(HashSet()) { it.path }
            db.markDescendantsDeleted(path, mountDelete = true, keep = keptPaths)
            keptPaths
        }
    }

    // (Lagging, live) children once no row-backed child differs; a second listing decides a difference once. Null: no listing.
    private suspend fun settledListing(
        path: String,
        root: String,
        observed: Map<String?, SyncEntry>,
        ownDeletes: Set<String>,
        folderPath: String,
        db: StateDatabase,
        folders: LiveFolderList,
    ): Pair<List<CloudItem>, List<CloudItem>>? {
        var children = snapshotListing(path, root) ?: return null
        repeat(2) { attempt ->
            val (lagging, live) = children.filter { !it.deleted && !it.trashed }.partition { child ->
                listedChildPassesOver(child, observed[child.id], ownDeletes, db) { listedGhostIsGone(provider, it, log) }
            }
            val changed = live.firstNotNullOfOrNull { child ->
                val row = observed[child.id]
                differsFromObserved(child, row).takeIf { it.isNotEmpty() }?.let { ChangedChild(child, row, it) }
            } ?: return lagging to live
            if (changed.row == null || attempt == 1) throw refusedChild(changed, children, folderPath, db, folders, log)
            LogPath.info(
                log,
                "rmdir snapshot guard retrying listing of {} after change on {} changed_fields={}",
                LogPath.hashed(path),
                LogPath.hashed(changed.child.path),
                changed.fields,
            )
            children = snapshotListing(path, root) ?: return null
        }
        return null
    }

    private suspend fun finishFileDelete(path: String, onFileDeleted: (suspend () -> Unit)?) {
        db.markDeleted(path, mountDelete = true)
        onFileDeleted?.invoke()
    }

    // A lagging poll must not let a cascading delete erase a child the mount never saw, or a file whose cloud version
    // moved on. No provider has an atomic subtree guard, so a write after this probe can still race.
    // A listing can also lag this mount's own deletes (Internxt's lags a trash by minutes): a listed child without a row
    // passes when the mount deleted that id within the lag window, or it is DELETED in the rows and confirmed gone by
    // id (listedChildPassesOver), and no alive row holds it. A new id, a TRASHED tombstone or a failed probe refuse.
    private suspend fun checkFolderDeleteSnapshot(folder: SyncEntry) {
        val prefix = folder.path.trimEnd('/') + "/"
        val below = db.getEntriesByPrefix(prefix).filter { it.remoteId != null }
        val observed = below.associateBy { it.remoteId }
        // A row indexed after a client was last told the folder whole is a child its comparison cannot have seen.
        refuseIndexedAfterWholeListing(below, folders.lastWholeListing(PathNormalizer.nfc(folder.path)), folder.path, log)
        // Read only when a listed child has no row.
        val ownDeletes by lazy {
            db.recovery.recentlyDeletedRemoteIds(Instant.now().minus(RemoteGather.LAGGING_LISTING_WINDOW))
        }
        val pending = ArrayDeque<String>()
        val root = remotePathOf(folder.path, folder)
        pending.add(root)
        val visited = mutableSetOf<String>()
        var passedOver = 0
        while (pending.isNotEmpty()) {
            val path = pending.removeFirst()
            // A listing that repeats a folder cannot be compared.
            if (!visited.add(path)) throw UnobservedChildException(UnobservedChildException.REPEATED_LISTING, path)
            val (lagging, live) = settledListing(path, root, observed, ownDeletes, folder.path, db, folders) ?: return
            passedOver += lagging.size
            for (child in live) {
                if (child.isFolder) pending.add(child.path)
            }
        }
        if (passedOver > 0) {
            log.debug("#635: the listing below {} still shows {} item(s) this mount holds deleted; passed over", folder.path, passedOver)
        }
    }

    // Null when [root] is already gone in the cloud.
    @Suppress("TooGenericExceptionCaught") // any failure is classified: already gone, or rethrown unchanged
    internal suspend fun snapshotListing(
        path: String,
        root: String,
    ): List<CloudItem>? =
        try {
            provider.listChildren(path)
        } catch (e: Exception) {
            if (path == root && isAlreadyGone(e)) null else throw e
        }

    // The classification shared with the mirror (RemoteErrors).
    private fun isAlreadyGone(e: Throwable): Boolean = org.krost.unidrive.engine.RemoteErrors.isAlreadyGone(e)
}
