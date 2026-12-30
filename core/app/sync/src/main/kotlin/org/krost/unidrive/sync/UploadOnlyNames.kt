package org.krost.unidrive.sync

import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import kotlin.coroutines.cancellation.CancellationException

/** #1751: an upload-only pass moves no local file, so an item another device renamed ([PlannedMoves] marks it) gets its old name back in the cloud. */
internal class UploadOnlyNames(
    private val db: StateDatabase,
    private val syncRoot: Path,
    private val inCloud: suspend (path: String) -> CloudItem?,
    private val moveInCloud: suspend (SyncAction.MoveRemote, SyncEntry) -> CloudItem,
    private val recordMove: (SyncAction.MoveRemote, SyncEntry, CloudItem) -> Unit,
    private val warn: (String) -> Unit,
) {
    private val log = LoggerFactory.getLogger(UploadOnlyNames::class.java)
    private val waiting = HashSet<String>()

    /** Runs before the scan, which then sees one name on both sides. True when some items keep their new name: see [withoutWaiting]. */
    suspend fun restore(
        keepsCloudName: (SyncEntry) -> Boolean,
        simulated: ((SyncEntry) -> CloudItem)?,
    ): Boolean {
        waiting.clear()
        val open = marked(keepsCloudName)
        val seen = HashSet<String>()

        suspend fun restoreOne(
            marked: SyncEntry,
            from: String,
        ) {
            if (!seen.add(from)) return
            open.firstOrNull { (row, _) -> row.path == from }?.let { (occupant, itsSource) -> restoreOne(occupant, itsSource) }
            val row = db.getEntryByRemoteId(checkNotNull(marked.remoteId)) ?: return
            if (!isPresent(from) && isPresent(row.path)) db.clearPendingLocal(row.path)
            if (!isHere(row, from)) return
            val twice = isPresent(row.path) && open.none { (_, source) -> source == row.path } && !isSameFile(from, row.path)
            val problem = if (twice) "there is a ${row.path} on this computer as well. $SETTLE" else problemMovingBack(row, from, simulated)
            if (problem == null) {
                LogPath.warn(log, "Upload-only pass: {} was renamed to {} in the cloud and has its old name back there", LogPath.hashed(from), LogPath.hashed(row.path))
                warn("$from was renamed to ${row.path} in the cloud. An upload-only pass keeps this computer's names, so it has the name $from there again. $KEEP")
            } else {
                LogPath.warn(log, "Upload-only pass: {} keeps the name {} in the cloud, and its changes wait", LogPath.hashed(from), LogPath.hashed(row.path))
                warn("$from was renamed to ${row.path} in the cloud and keeps that name for now, and its changes here are not sent: $problem")
                waiting += listOf(from, row.path)
            }
        }
        for ((row, from) in open.sortedBy { (_, from) -> from.count { it == '/' } }) restoreOne(row, from)
        return waiting.isNotEmpty()
    }

    @Suppress("TooGenericExceptionCaught") // whatever a provider throws, the item waits and the pass goes on, as for a failed action
    private suspend fun problemMovingBack(
        row: SyncEntry,
        path: String,
        simulated: ((SyncEntry) -> CloudItem)?,
    ): String? {
        val parent = path.substringBeforeLast('/')
        val move = SyncAction.MoveRemote(path, row.path, checkNotNull(row.remoteId), db.getEntry(parent)?.remotePath?.let { it + path.removePrefix(parent) })
        return try {
            val there = inCloud(move.remoteTarget ?: path)
            if ((there != null && there.id != row.remoteId) || db.getEntry(path)?.remoteId?.let { it != row.remoteId } == true) {
                "another item has the name $path there now. $SETTLE"
            } else {
                // A pass that died after its move left the item there already.
                val moved = there?.takeIf { it.name == path.substringAfterLast('/') } ?: simulated?.invoke(row) ?: moveInCloud(move, row)
                db.batch {
                    val below = db.getEntriesByPrefix("$path/").filter { it.remoteId != null }.associateWith { db.pendingLocalMarkAt(it.path) }
                    recordMove(move, row, moved)
                    db.putBack(below)
                }
                null
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: AuthenticationException) {
            throw e
        } catch (e: Exception) {
            LogPath.warn(log, "Could not give {} its old name back in the cloud: {}: {}", LogPath.hashed(row.path), e.javaClass.simpleName, LogPath.atDebug(e.message))
            "giving it the old name back failed (${e.message}). The next upload-only pass tries again."
        }
    }

    /** [plan] without what is at or below an item that has another name in the cloud: sent now, it would make a second item there. */
    fun withoutWaiting(
        plan: List<SyncAction>,
        keepsCloudName: (SyncEntry) -> Boolean,
    ): List<SyncAction> {
        val learned = marked(keepsCloudName).filter { (row, from) -> from !in waiting && isHere(row, from) }
        for ((row, from) in learned) {
            if (plan.none { it.touches(setOf(from, row.path)) }) continue
            warn("$from was renamed to ${row.path} in the cloud, so its changes here wait for the next pass. An upload-only one gives it the name $from back there and sends them. $KEEP")
        }
        val names = waiting + learned.flatMap { (row, from) -> listOf(from, row.path) }
        return if (names.isEmpty()) plan else plan.filterNot { it.touches(names) }
    }

    private fun SyncAction.touches(names: Set<String>): Boolean =
        listOfNotNull(path, (this as? SyncAction.MoveRemote)?.fromPath).any { at -> at in names || ancestors(at).any { it in names } }

    private fun marked(keepsCloudName: (SyncEntry) -> Boolean): List<Pair<SyncEntry, String>> =
        db.pendingLocalMarks().filter { (row, mark) -> PendingLocal.isPlanned(mark) && !keepsCloudName(row) }.map { (row, mark) -> row to checkNotNull(PendingLocal.moveFrom(mark)) }.filterNot { (row, from) -> isParkedPath(from) || from == row.path }

    private fun isPresent(path: String): Boolean = safeResolveLocalOrNull(syncRoot, path)?.let { Files.exists(it, NOFOLLOW_LINKS) } == true

    // Gone, or something else there: the user's own change, which the normal plan sends.
    private fun isHere(
        row: SyncEntry,
        path: String,
    ): Boolean = safeResolveLocalOrNull(syncRoot, path)?.let { if (row.isFolder) Files.isDirectory(it, NOFOLLOW_LINKS) else Files.isRegularFile(it, NOFOLLOW_LINKS) } == true

    private fun isSameFile(
        one: String,
        other: String,
    ): Boolean = Files.isSameFile(checkNotNull(safeResolveLocalOrNull(syncRoot, one)), checkNotNull(safeResolveLocalOrNull(syncRoot, other)))

    private companion object {
        const val KEEP = "To keep a new name from the cloud, run a normal sync before the next upload-only one."
        const val SETTLE = "Run a normal sync to settle the name."
    }
}
