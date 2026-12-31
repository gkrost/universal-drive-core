package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.RenameIntent
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

/**
 * A mount rename that moves an item in the cloud is recorded in state.db before the move ([begin]) and the record goes
 * once row and cache copy are at the new path. Once the cloud moved the rename stands: a copy that cannot follow yet
 * stays owed, and a daemon stopped before the row moved finds the item at the new path. A never-uploaded item's rename
 * is recorded before its only copy moves.
 *
 * [settleAll] finishes what is owed at start, before the replay looks for copies; [blocks] does it before a verb on a
 * path, which is busy while a record stays. Meanwhile nothing writes to either path: a create at the old name would
 * truncate the copy, a read at the new one would download over an unsynced edit.
 */
internal class RenameRollForward(
    private val stateDb: StateDatabase,
    private val mount: MountEngine,
    // Throws when it cannot move; no copy is a no-op.
    private val moveCacheCopy: (oldPath: String, newPath: String) -> Unit,
) {
    private val log = LoggerFactory.getLogger(RenameRollForward::class.java)

    // Read once: only this class writes them.
    private val owed: ConcurrentHashMap<String, RenameIntent> by lazy { ConcurrentHashMap(readRecords().associateBy { it.oldPath }) }

    // Running renames settle themselves.
    private val running = ConcurrentHashMap.newKeySet<String>()
    private val settling = Mutex()

    /** Before the cloud move of [remoteId]; [ghost]: see [RenameIntent]. */
    fun begin(
        oldPath: String,
        newPath: String,
        remoteId: String?,
        ghost: Boolean,
    ): RenameIntent {
        val intent = RenameIntent(oldPath, newPath, remoteId, ghost)
        stateDb.recordRenameIntent(intent)
        running += oldPath
        owed[oldPath] = intent
        return intent
    }

    /** The cloud move failed: nothing is owed. */
    fun abandon(intent: RenameIntent) {
        forget(intent)
        running -= intent.oldPath
    }

    /** Stopped half way: the record stays. */
    fun interrupted(intent: RenameIntent) {
        running -= intent.oldPath
    }

    /** Cloud and row moved: the copy follows now or later. */
    fun finish(intent: RenameIntent) {
        try {
            moveCopy(intent)
        } finally {
            running -= intent.oldPath
        }
    }

    /** Renames that ran but whose copy has not followed, by old path. */
    val owedByOldPath: Map<String, RenameIntent> get() = owed

    /** Whether something is still owed at [path] after one more try; true while a rename runs. */
    suspend fun blocks(path: String): Boolean {
        if (owed.isEmpty()) return false
        val related = owed.values.filter { it.names(path) }
        if (related.isEmpty()) return false
        if (related.any { it.oldPath in running }) return true
        for (intent in related) settle(intent)
        return owed.values.any { it.names(path) }
    }

    /** Daemon start. */
    suspend fun settleAll() {
        for (intent in owed.values.toList()) if (intent.oldPath !in running) settle(intent)
    }

    @Suppress("TooGenericExceptionCaught") // whatever stops it, the record stays and the next request or start tries again
    private suspend fun settle(intent: RenameIntent) =
        settling.withLock {
            if (owed[intent.oldPath] != intent) return@withLock // finished meanwhile
            try {
                if (intent.local) {
                    // Local rename: the row left at the old path is its own and follows the copy; nothing is adopted.
                    if (rowStayed(intent)) {
                        stateDb.renamePrefix(intent.oldPath, intent.newPath)
                    } else {
                        // The upload may have landed during the rename: an old row with a cloud id is moved by it. A row at
                        // the new path only owes the copy. Anything else keeps the record.
                        val oldRow = stateDb.getEntry(intent.oldPath)
                        val newRow = stateDb.getEntry(intent.newPath)
                        val landedId = oldRow?.remoteId
                        when {
                            oldRow == null || newRow != null -> Unit // the copy's move below settles the rest
                            landedId != null ->
                                mount.renameRemote(intent.oldPath, intent.newPath)
                            else -> {
                                log.warn(
                                    "rename of {} to {}: the row at the old path carries no movable cloud id; the record stays and both names answer busy",
                                    LogPath.of(intent.oldPath),
                                    LogPath.of(intent.newPath),
                                )
                                log.debug(
                                    "rename of {} to {}: the row at the old path carries no movable cloud id; the record stays and both names answer busy",
                                    intent.oldPath,
                                    intent.newPath,
                                )
                                return@withLock
                            }
                        }
                    }
                } else {
                    // The daemon stopped before the row followed, or before the cloud move.
                    if (rowStayed(intent) && !rollRowForward(intent)) return@withLock
                    if (intent.ghost) adoptGhostItem(intent)
                }
                moveCopy(intent)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("rename of {} to {} could not be finished yet ({}): {}", LogPath.of(intent.oldPath), LogPath.of(intent.newPath), e.javaClass.simpleName)
                log.debug("rename of {} to {} could not be finished yet ({}): {}", intent.oldPath, intent.newPath, e.javaClass.simpleName, e.message)
            }
        }

    // The rename's own row (a ghost's has no id yet), not one an enumeration brought there since.
    private fun rowStayed(intent: RenameIntent): Boolean {
        val row = stateDb.getEntry(intent.oldPath) ?: return false
        return if (intent.ghost) row.remoteId == null else row.remoteId == intent.remoteId
    }

    // Asks the cloud whether it moved the item; if not, the rename is forgotten. Throws when it cannot ask.
    private suspend fun rollRowForward(intent: RenameIntent): Boolean {
        val moved = movedItemOrNull(intent)
        if (moved == null) {
            LogPath.info(log, "rename of {} to {}: the cloud never moved the item; the file stays where it was", LogPath.hashed(intent.oldPath), LogPath.hashed(intent.newPath))
            forget(intent)
            return false
        }
        mount.followRemoteMove(intent.oldPath, intent.newPath, moved)
        LogPath.info(log, "rename of {} to {}: the cloud had moved the item before the daemon stopped; its row followed", LogPath.hashed(intent.oldPath), LogPath.hashed(intent.newPath))
        return true
    }

    // On a path-keyed provider the moved item has the new path's key, so the id alone proves nothing: the old path is empty.
    private suspend fun movedItemOrNull(intent: RenameIntent): CloudItem? {
        val id = intent.remoteId ?: return null
        val item = mount.remoteItemOrNull(intent.newPath) ?: return null
        if (item.id == id) return item
        val row = stateDb.getEntry(intent.oldPath)
        val key = PathKeys.moved(id, mount.remotePathOf(intent.oldPath, row), mount.remotePathOf(intent.newPath, entry = null))
        if (key != item.id || (row != null && row.isFolder != item.isFolder)) return null
        return item.takeIf { mount.remoteItemOrNull(intent.oldPath) == null }
    }

    // A ghost's row takes the moved item's id.
    private suspend fun adoptGhostItem(intent: RenameIntent) {
        val row = stateDb.getEntry(intent.newPath) ?: return
        if (row.remoteId != null) return
        val item = movedItemOrNull(intent) ?: return
        stateDb.upsertEntry(
            row.copy(
                remoteId = item.id,
                remoteHash = item.hash,
                remoteVersion = item.version,
                remoteSize = item.size,
                remoteModified = item.modified,
                remoteContentId = item.contentId,
                // The row's own item, so its stored object moves with the answer.
                storedObject = item.storedObject ?: row.storedObject,
            ),
        )
    }

    @Suppress("TooGenericExceptionCaught") // whatever the file system answers, the copy stays where it is and the record keeps it owed
    private fun moveCopy(intent: RenameIntent) {
        try {
            moveCacheCopy(intent.oldPath, intent.newPath)
        } catch (e: Exception) {
            log.warn(
                "rename of {} to {}: the cache copy could not follow yet ({}); it stays where it is and the move is tried again",
                LogPath.of(intent.oldPath),
                LogPath.of(intent.newPath),
                e.javaClass.simpleName,
            )
            log.debug(
                "rename of {} to {}: the cache copy could not follow yet ({}: {}); it stays where it is and the move is tried again",
                intent.oldPath,
                intent.newPath,
                e.javaClass.simpleName,
                e.message,
            )
            return
        }
        forget(intent)
    }

    private fun forget(intent: RenameIntent) {
        stateDb.clearRenameIntent(intent.oldPath)
        owed.remove(intent.oldPath, intent)
    }

    // A read that fails names no record.
    @Suppress("TooGenericExceptionCaught")
    private fun readRecords(): List<RenameIntent> =
        try {
            stateDb.renameIntents()
        } catch (e: Exception) {
            LogPath.warn(log, "the recorded renames could not be read: {}: {}", e.javaClass.simpleName, LogPath.atDebug(e.message))
            emptyList()
        }
}
