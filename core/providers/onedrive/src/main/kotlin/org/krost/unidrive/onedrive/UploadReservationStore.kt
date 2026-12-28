package org.krost.unidrive.onedrive

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.ResumeSessionStore
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import java.nio.file.Path
import java.time.Duration
import java.time.Instant

/**
 * #69: the empty items this profile's own upload sessions reserved, by remote path and item id.
 *
 * On OneDrive Personal, `createUploadSession` with `conflictBehavior=fail` creates the target at once as an empty file; the
 * final chunk fills it (same id), a `DELETE` of the session removes it (measured). When the session is lost, the item stays
 * and the next create of the file meets it. Only an empty item this store knows may be completed into: by its recorded id,
 * or, when the session's answer never arrived (#1672), by an [Announcement]. Any other empty file is someone's, and is kept.
 *
 * An entry outlives its session, as the item can: it goes when an upload to the path completes, or after [MAX_AGE].
 */
internal class UploadReservationStore(
    storeDir: Path,
    private val now: () -> Instant = Instant::now,
) {
    @Serializable
    data class Reservation(
        val itemId: String,
        val recordedAt: String, // ISO-8601 Instant
        // gkrost/universal-drive-core#1385: the server's clock (the `Date` of the session create's answer, whole seconds): an
        // item created before it may predate the session and is never deleted as its placeholder. Null in older entries.
        val sessionServerTime: String? = null,
    )

    // A session create that was sent: when, by the server's clock, and the file times it asked for.
    @Serializable
    data class Announcement(
        val recordedAt: String,
        val serverTime: String,
        val created: String,
        val modified: String,
    )

    private val store = ResumeSessionStore(storeDir, Reservation.serializer(), fileName = FILE_NAME)
    private val announcements = ResumeSessionStore(storeDir, Announcement.serializer(), fileName = ANNOUNCEMENTS_FILE_NAME)

    // Called before the request. An open note stays: its answer never came, so the item at the name may be its. True when written.
    @Synchronized
    fun announce(
        remotePath: String,
        serverTime: Instant?,
        times: FileSystemInfo?,
    ): Boolean {
        val created = times?.createdDateTime ?: return false
        val modified = times.lastModifiedDateTime ?: return false
        if (serverTime == null) return false
        val open = announcements.load().filterValues { fresh(it.recordedAt) }
        if (remotePath in open) return false
        announcements.replace(open + (remotePath to Announcement(now().toString(), serverTime.toString(), created, modified)))
        return true
    }

    @Synchronized
    fun withdraw(remotePath: String) {
        val map = announcements.load()
        if (remotePath in map) announcements.replace(map - remotePath)
    }

    // [item] is what an unanswered create made: no older than the request, with exactly the file times it asked for. The clock
    // alone is no proof: the request may never have arrived, and someone else made the item since.
    @Synchronized
    fun announced(
        remotePath: String,
        item: DriveItem,
    ): Boolean {
        val note = announcements.load()[remotePath]?.takeIf { fresh(it.recordedAt) } ?: return false
        val createdOnServer = instant(item.createdDateTime) ?: return false
        return !createdOnServer.isBefore(Instant.parse(note.serverTime)) &&
            instant(item.fileSystemInfo?.createdDateTime) == Instant.parse(note.created) &&
            instant(item.fileSystemInfo?.lastModifiedDateTime) == Instant.parse(note.modified)
    }

    private fun instant(text: String?): Instant? = text?.let { runCatching { Instant.parse(it) }.getOrNull() }

    private fun fresh(recordedAt: String): Boolean = Instant.parse(recordedAt).isAfter(now().minus(MAX_AGE))

    /** Records that this profile's upload session, created at [sessionServerTime] by the server's clock, reserved the empty item [itemId] at [remotePath]. */
    @Synchronized
    fun record(
        remotePath: String,
        itemId: String,
        sessionServerTime: Instant? = null,
    ) {
        val map = store.load().filterValues { fresh(it.recordedAt) }.toMutableMap()
        map[remotePath] = Reservation(itemId, now().toString(), sessionServerTime?.toString())
        store.replace(map)
        withdraw(remotePath)
    }

    /** Whether [itemId] is the item an upload session of this profile reserved at [remotePath]. */
    @Synchronized
    fun holds(
        remotePath: String,
        itemId: String,
    ): Boolean {
        val reservation = store.load()[remotePath] ?: return false
        return reservation.itemId == itemId && fresh(reservation.recordedAt)
    }

    /** The reservation an upload session of this profile recorded at [remotePath], null when none is recorded. */
    @Synchronized
    fun reserved(remotePath: String): Reservation? =
        store.load()[remotePath]?.takeIf { fresh(it.recordedAt) }

    /** Drops the reservation of [remotePath]: an upload to it completed, or its item was removed. */
    @Synchronized
    fun release(remotePath: String) {
        val map = store.load().toMutableMap()
        if (map.remove(remotePath) != null) store.replace(map)
        withdraw(remotePath)
    }

    companion object {
        const val FILE_NAME: String = "upload_reservations.json"
        const val ANNOUNCEMENTS_FILE_NAME: String = "upload_announcements.json"
        val MAX_AGE: Duration = Duration.ofDays(30)
    }
}

private val reservationLog = org.slf4j.LoggerFactory.getLogger(UploadReservationStore::class.java)

// A `fail` session was just created for a new name: the item at the path is the empty one it reserved (no other upload can
// create that name while the session holds it). Its id is recorded. Best effort: a failed lookup leaves the announcement.
internal suspend fun GraphApiService.recordReservedItem(
    remotePath: String,
    sessionServerTime: java.time.Instant?,
) {
    val item =
        try {
            getItemByPath(remotePath)
        } catch (e: GraphApiException) {
            return reservationLookupFailed(remotePath, e)
        } catch (e: java.io.IOException) {
            return reservationLookupFailed(remotePath, e)
        } catch (e: kotlinx.serialization.SerializationException) {
            return reservationLookupFailed(remotePath, e)
        }
    if (item.isFolder || item.file == null || item.size != 0L) return
    uploadReservations.record(remotePath, item.id, sessionServerTime)
    reservationLog.debug("Upload session of {} reserved the empty item {}", remotePath, item.id)
}

private fun reservationLookupFailed(
    remotePath: String,
    e: Exception,
) = reservationLog.debug("The item reserved by the upload session of {} could not be looked up ({})", remotePath, e.message)
