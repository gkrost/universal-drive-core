package org.krost.unidrive.hydration

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.RemoteOperationGuard
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.EnumerationStatus
import org.krost.unidrive.sync.PathNormalizer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Browse while the first scan runs: the rows of a folder state.db does not know yet, listed from the provider and saved
 * the way the scan saves them. A first enumeration writes its rows only at its end, hours on a big drive.
 *
 *  - **When.** Only while no enumeration has completed (`delta_cursor` empty) and the folder holds no row from the
 *    cloud. Both: a scope change empties the cursor on a populated database, and a pending upload is a row too.
 *  - **Which folder.** The root, or a folder whose own row came from the cloud; not outside the scope, in the trash or
 *    in a view.
 *  - **What is saved.** The scan's own merge on the items the scan would admit; a twin is left to the scan, and a
 *    pending upload's row is left alone.
 *  - **Race with the scan.** The scan's sweep keeps a row written after its listing began
 *    (`RemoteGather.detectMissingAfterFullSync`), so nothing saved here is reaped by it.
 *  - **Cost.** One listing per folder, [maxConcurrent] at once; an empty folder is not asked again for [emptyTtlMs].
 *  - **Failure.** A failed listing fails the `hydration.list`: an empty answer would pass for the folder's content. A
 *    folder gone in the cloud answers from state.db.
 */
internal class LiveFolderList(
    private val db: StateDatabase,
    private val gather: RemoteGather,
    private val guard: RemoteOperationGuard,
    // The row's remote path, else the nearest folder above's, else the path itself.
    private val remotePathOf: (path: String, row: SyncEntry?) -> String,
    // Runs with the mount's credential watch.
    private val listRemote: suspend (remotePath: String) -> List<CloudItem>,
    private val log: Logger,
    private val maxConcurrent: Int = MAX_CONCURRENT,
    private val emptyTtlMs: Long = EMPTY_TTL_MS,
    // Full resolution, like a row's lastSynced.
    private val now: () -> Instant = Instant::now,
) {
    private fun nowMs(): Long = now().toEpochMilli()

    // Striped, so the set of folders needs no clean-up.
    private val folderLocks = Array(LOCK_STRIPES) { Mutex() }
    private val permits = Semaphore(maxConcurrent)

    // When a folder was last found empty in the cloud (epoch ms).
    private val foundEmpty = ConcurrentHashMap<String, Long>()

    // When this daemon last listed a folder from the cloud (epoch ms).
    private val listedAt = ConcurrentHashMap<String, Long>()

    /** [folder] is an NFC engine path, "" the root. */
    fun listedAtMs(folder: String): Long? = listedAt[folder]

    /**
     * Whether the rows of [folder] are the whole folder (`hydration.list` `complete`): a full enumeration has completed
     * since the last cursor reset, not incompletely, with no recovery listing running; or this daemon listed the folder
     * live. A folder an interrupted scan filled in part is not covered.
     *
     * Asking answers a client's list, so a covered folder is noted as whole now ([lastWholeListing]).
     */
    fun coverage(
        folder: String,
        status: EnumerationStatus,
    ): ListingCoverage {
        if (!CursorState(db).deltaCursor.isNullOrEmpty() && status.lastScanComplete != false && !status.recovery) {
            return noted(PathNormalizer.nfc(folder), ListingCoverage(true, status.lastSuccessAtMs))
        }
        val path = PathNormalizer.nfc(folder)
        return listedAtMs(path)?.let { noted(path, ListingCoverage(true, it)) } ?: ListingCoverage(false, null)
    }

    // At full resolution: a stamp cut to milliseconds would count a row written just before it as indexed after it.
    private val listedToClient = ConcurrentHashMap<String, Instant>()

    private fun noted(
        folder: String,
        coverage: ListingCoverage,
    ): ListingCoverage {
        if (listedToClient.size >= EMPTY_MEMORY_CAP) listedToClient.clear()
        listedToClient[folder] = now()
        return coverage
    }

    /**
     * When a client could last read [folder] whole (live listing or `complete` answer), or null. The folder delete's
     * window guard refuses rows indexed after it: the client's comparison cannot have seen them.
     */
    fun lastWholeListing(folder: String): Instant? {
        val live = listedAt[folder]?.let(Instant::ofEpochMilli)
        val told = listedToClient[folder]
        return if (live == null || (told != null && told.isAfter(live))) told else live
    }

    /**
     * Null when the folder is answered from state.db. [folder] has no trailing slash ("" is the root).
     */
    suspend fun rowsOrNull(folder: String): List<SyncEntry>? {
        val path = PathNormalizer.nfc(folder)
        if (!CursorState(db).deltaCursor.isNullOrEmpty()) return null
        if (path.isNotEmpty() && guard.isReadOnlyPath(path)) return null
        val folderRow = if (path.isEmpty()) null else db.getEntry(path)?.takeIf { it.isFolder && it.remoteId != null } ?: return null
        if (knowsCloudRows(path) || recentlyEmpty(path)) return null
        return folderLocks[Math.floorMod(path.hashCode(), LOCK_STRIPES)].withLock {
            // A caller that waited finds the rows the first one saved.
            if (knowsCloudRows(path) || recentlyEmpty(path)) return@withLock null
            permits.withPermit { list(path, folderRow) }
        }
    }

    /**
     * Gives the live item [child] of the listing [siblings] its row as the scan would. False when the scan would not
     * admit it (scope, path, a twin by NFC or by case where the profile folds case) or nothing was written.
     */
    fun indexUnobserved(
        child: CloudItem,
        siblings: List<CloudItem>,
    ): Boolean {
        val path = PathNormalizer.nfc(child.path)
        val key = gather.gatherKey(path)
        val namesakes = siblings.filter { gather.gatherKey(PathNormalizer.nfc(it.path)) == key }
        val (changes, withheld) = admitted(namesakes, path.substringBeforeLast('/', ""))
        if (withheld || changes.values.singleOrNull()?.id != child.id) return false
        val merge = db.batch { gather.updateRemoteEntries(changes, gather.canonicalToLocalTop(changes), changes, keepPendingUploads = true) }
        return merge.changedPaths.isNotEmpty()
    }

    @Suppress("TooGenericExceptionCaught") // only a not-found answer is absence; whatever else the provider throws fails the list
    private suspend fun list(
        path: String,
        folderRow: SyncEntry?,
    ): List<SyncEntry>? {
        val remoteFolder = remotePathOf(path, folderRow)
        val listed =
            try {
                listRemote(remoteFolder.ifEmpty { "/" })
            } catch (e: Exception) {
                if (!RemoteErrors.isNotFound(e)) throw e
                // Deleted in the cloud since: the scan reaps the row.
                LogPath.info(log, "live list: {} is gone in the cloud; answering from state", LogPath.hashed(path))
                return null
            }
        val listedAtMs = nowMs()
        val (changes, withheld) = admitted(listed, remoteFolder.trimEnd('/'))
        if (changes.isEmpty()) {
            // Coverage only for a folder empty in fact, not one whose twins the scan still owes.
            if (!withheld) noteListed(path, listedAtMs)
            noteEmpty(path)
            return null
        }
        // One transaction, which is the lock against a concurrent chunk of the scan's merge.
        db.batch { gather.updateRemoteEntries(changes, gather.canonicalToLocalTop(changes), changes, keepPendingUploads = true) }
        // Only after a complete merge; a failure or withheld twins leave the reply not complete.
        if (!withheld) noteListed(path, listedAtMs)
        LogPath.info(log, "live list: {} item(s) of {} read from the cloud ahead of the first scan", changes.size, LogPath.hashed(path.ifEmpty { "/" }))
        return db.listDirectChildren(path)
    }

    private fun noteListed(
        path: String,
        atMs: Long,
    ) {
        if (listedAt.size >= EMPTY_MEMORY_CAP) listedAt.clear()
        listedAt[path] = atMs
    }

    // What the scan would admit, by NFC remote path, and whether some were withheld.
    private fun admitted(
        listed: List<CloudItem>,
        remoteFolder: String,
    ): Pair<Map<String, CloudItem>, Boolean> {
        val folder = PathNormalizer.nfc(remoteFolder)
        val seen =
            listed
                .asSequence()
                .filter { !it.deleted && !it.trashed && !it.accessRevoked }
                .mapNotNull(gather::resolveItemPath)
                .filter { it.path.substringBeforeLast('/', "") == folder && gather.isTracked(it.path) }
                .toList()
        // The scan places both of one name under decorated names, so neither is written.
        val twinned = seen.groupingBy { it.path }.eachCount().filterValues { it > 1 }.keys
        return seen.filter { it.path !in twinned }.associateByTo(LinkedHashMap<String, CloudItem>()) { it.path } to twinned.isNotEmpty()
    }

    // A row from the cloud, not a pending upload's.
    private fun knowsCloudRows(path: String): Boolean = db.hasCloudChild(path)

    private fun recentlyEmpty(path: String): Boolean {
        val at = foundEmpty[path] ?: return false
        if (nowMs() - at < emptyTtlMs) return true
        foundEmpty.remove(path, at)
        return false
    }

    private fun noteEmpty(path: String) {
        if (foundEmpty.size >= EMPTY_MEMORY_CAP) foundEmpty.clear()
        foundEmpty[path] = nowMs()
    }

    companion object {
        /** Explorer asks for many folders together, each a request to the drive. */
        const val MAX_CONCURRENT: Int = 4

        /** How long an empty folder is believed. */
        const val EMPTY_TTL_MS: Long = 10_000L

        private const val LOCK_STRIPES: Int = 32
        private const val EMPTY_MEMORY_CAP: Int = 4_096
    }
}

/** Whether a listing is the whole folder, and as of when ([LiveFolderList.coverage]). */
data class ListingCoverage(
    val complete: Boolean,
    val listedAtMs: Long?,
)
