package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.RemoteErrors
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.slf4j.Logger

/**
 * Fills `remote_content_id` for rows written before the column, once per profile, from one listing per folder. The
 * merge records it only for delivered items and Internxt's poll delivers only changes, so old rows would never get one,
 * and a client could not tell their renames from new bytes.
 *
 *  - **Which rows.** Alive files with a remote id and no content id, unless the cache copy may hold an unsynced edit.
 *    Trash and view folders are skipped.
 *  - **What is written.** The item's [CloudItem.contentId], only when the listing shows the version the row records
 *    ([isRowsVersion]); a compare-and-set of that column alone ([StateDatabase.fillContentId]).
 *  - **The client.** The merge does not report such a row, so each folder filled is announced ([Mount.folderFilled]);
 *    the folder, not each file, since a client turns too many paths into a walk of everything.
 *  - **Resume.** The cursor ([AFTER_KEY]) commits with each folder's rows; [DONE] under [STATE_KEY] ends it for good.
 *    Only after an enumeration has completed (a first scan records ids itself).
 *  - **Failure.** A not-found folder is passed over. Another failure stops the pass there; it is a strike only while
 *    the provider is reachable and the credentials stand, and after [MAX_STRIKES] the folder is passed over.
 */
internal class ContentIdBackfill(
    private val db: StateDatabase,
    // CloudProvider.reportsContentIds; false makes a pass do nothing.
    private val reportsContentIds: Boolean,
    private val mount: Mount,
    private val log: Logger,
    private val pageFolders: Int = PAGE_FOLDERS,
) {
    /** What a pass asks of [MountEngine]. */
    interface Mount {
        /** Trash and views: no provider folder behind them. */
        fun isReadOnlyPath(path: String): Boolean

        /** `RemoteEnumeration.ReapGuards.holdsUnsyncedEdit`. */
        fun holdsUnsyncedEdit(row: SyncEntry): Boolean

        /** `MountEngine.remotePathOf`. */
        fun remotePathOf(
            path: String,
            row: SyncEntry?,
        ): String

        /** With the mount's credential watch. */
        suspend fun listRemote(remotePath: String): List<CloudItem>

        /** False while the last enumeration attempt failed: a failing listing then says nothing about its folder. */
        fun providerReachable(): Boolean

        /** The daemon's pause holds the pass. */
        suspend fun beforeFolder()

        /** [folder] is an engine path, "" for the root. */
        fun folderFilled(folder: String)
    }

    /** What one [pass] did. */
    sealed class Outcome {
        /** The provider names no content. */
        data object NotNeeded : Outcome()

        /** An earlier pass reached the end. */
        data object AlreadyDone : Outcome()

        /** A later pass looks again. */
        data object AwaitingFirstScan : Outcome()

        /** Reached the end. */
        data class Finished(
            val folders: Int,
            val filled: Int,
        ) : Outcome()

        /** The next pass starts at [folder]. */
        data class Stopped(
            val folder: String,
        ) : Outcome()
    }

    private sealed class FolderResult {
        data class Listed(
            val filled: Int,
        ) : FolderResult()

        data object PassedOver : FolderResult()

        data object Failed : FolderResult()
    }

    /** From the cursor to the end or the first folder whose listing fails. */
    suspend fun pass(): Outcome {
        if (!reportsContentIds) return Outcome.NotNeeded
        if (db.getSyncState(STATE_KEY) == DONE) return Outcome.AlreadyDone
        if (CursorState(db).deltaCursor.isNullOrEmpty()) return Outcome.AwaitingFirstScan
        LogPath.info(log, "content ids: filling the rows from before the column, after {}", db.getSyncState(AFTER_KEY)?.let { LogPath.hashed(it) } ?: "the start")
        var listed = 0
        var filled = 0
        while (true) {
            val page = db.foldersWithoutContentIds(db.getSyncState(AFTER_KEY), pageFolders)
            if (page.isEmpty()) break
            for (dir in page) {
                mount.beforeFolder()
                when (val result = folder(dir)) {
                    is FolderResult.Listed -> {
                        listed++
                        filled += result.filled
                    }
                    FolderResult.PassedOver -> Unit
                    FolderResult.Failed -> return Outcome.Stopped(dir)
                }
            }
        }
        db.setSyncState(STATE_KEY, DONE)
        log.info("content ids: done; this pass listed {} folder(s) and named the bytes of {} row(s)", listed, filled)
        return Outcome.Finished(listed, filled)
    }

    // [dir] has its trailing '/'. Its cursor commits with its rows.
    @Suppress("TooGenericExceptionCaught") // only a not-found answer passes the folder over; every other failure stops the pass
    private suspend fun folder(dir: String): FolderResult {
        val folder = dir.removeSuffix("/")
        val rows =
            if (folder.isNotEmpty() && mount.isReadOnlyPath(folder)) emptyList() else db.listDirectChildren(folder).filter(::wantsContentId)
        if (rows.isEmpty()) return passOver(dir)
        val listing =
            try {
                mount.listRemote(mount.remotePathOf(folder, if (folder.isEmpty()) null else db.getEntry(folder)).ifEmpty { "/" })
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (RemoteErrors.isNotFound(e)) {
                    LogPath.info(log, "content ids: {} is gone in the cloud; the refresh takes its rows", LogPath.hashed(folder.ifEmpty { "/" }))
                    return passOver(dir)
                }
                return failed(dir, e)
            }
        val items = listing.filter { !it.isFolder && !it.deleted && it.contentId != null }.associateBy { it.id }
        val named =
            db.batch {
                val named = rows.count { row -> items[row.remoteId]?.let { item -> isRowsVersion(row, item) && db.fillContentId(row, item.contentId!!) } == true }
                advance(dir)
                named
            }
        log.debug("content ids: {} of {} row(s) in {} named", named, rows.size, folder.ifEmpty { "/" })
        if (named > 0) mount.folderFilled(folder)
        return FolderResult.Listed(named)
    }

    private fun wantsContentId(row: SyncEntry): Boolean =
        !row.isFolder && row.remoteId != null && row.remoteContentId == null && !mount.holdsUnsyncedEdit(row)

    private fun passOver(dir: String): FolderResult {
        db.batch { advance(dir) }
        return FolderResult.PassedOver
    }

    // A strike against [dir] goes with the cursor.
    private fun advance(dir: String) {
        db.setSyncState(AFTER_KEY, dir)
        if (!db.getSyncState(STRIKES_KEY).isNullOrEmpty()) db.setSyncState(STRIKES_KEY, "")
    }

    private fun failed(
        dir: String,
        e: Exception,
    ): FolderResult {
        val folder = dir.removeSuffix("/").ifEmpty { "/" }
        val reason = e.message ?: e.javaClass.simpleName
        if (e is AuthenticationException || !mount.providerReachable()) {
            LogPath.info(log, "content ids: listing {} failed while the provider is out of reach ({}: {}); the next pass starts there", LogPath.hashed(folder), e.javaClass.simpleName, LogPath.atDebug(reason))
            return FolderResult.Failed
        }
        val recorded = db.getSyncState(STRIKES_KEY).orEmpty()
        val strikes = (if (recorded.substringAfter(' ') == dir) recorded.substringBefore(' ').toIntOrNull() ?: 0 else 0) + 1
        if (strikes >= MAX_STRIKES) {
            log.warn("content ids: listing {} failed {} times ({}); its rows keep no content id until their items change", LogPath.of(folder), strikes, e.javaClass.simpleName)
            log.debug("content ids: listing {} failed {} times ({}); its rows keep no content id until their items change", folder, strikes, reason)
            return passOver(dir)
        }
        db.setSyncState(STRIKES_KEY, "$strikes $dir")
        LogPath.info(log, "content ids: listing {} failed ({}: {}); the next pass starts there", LogPath.hashed(folder), e.javaClass.simpleName, LogPath.atDebug(reason))
        return FolderResult.Failed
    }

    companion object {
        /** `done` once a pass reached the end. */
        const val STATE_KEY: String = "content_id_backfill"
        const val DONE: String = "done"

        /** The last folder done, as [StateDatabase.foldersWithoutContentIds] names it. */
        const val AFTER_KEY: String = "content_id_backfill_after"

        /** `<strikes> <folder>`. */
        const val STRIKES_KEY: String = "content_id_backfill_strikes"

        /** Failed listings of one folder before it is passed over. */
        const val MAX_STRIKES: Int = 3

        /** Folders read from state.db at a time. */
        const val PAGE_FOLDERS: Int = 100

        /** The daemon's own catch-up poll and listings come first. */
        const val START_DELAY_MS: Long = 60_000L

        /** Delay after a stopped pass or a missing first scan. */
        const val RETRY_MS: Long = 10 * 60_000L


        /**
         * The merge's rule for keeping a content id (`RemoteGather.mergedContentId`): same item, size, hash and version;
         * without a token, size and modified time.
         */
        fun isRowsVersion(
            row: SyncEntry,
            item: CloudItem,
        ): Boolean =
            item.id == row.remoteId &&
                !item.isFolder &&
                item.size == row.remoteSize &&
                if (row.remoteHash != null || row.remoteVersion != null) {
                    item.hash == row.remoteHash && item.version == row.remoteVersion
                } else {
                    row.remoteModified != null && item.modified == row.remoteModified
                }
    }
}
