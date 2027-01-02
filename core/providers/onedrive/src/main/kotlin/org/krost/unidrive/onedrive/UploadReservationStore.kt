package org.krost.unidrive.onedrive

import kotlinx.serialization.Serializable
import org.krost.unidrive.io.ResumeSessionStore
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import java.nio.file.Path
import java.time.Duration
import java.time.Instant

/**
 * Empty placeholder items reserved by this profile's chunked creates, keyed by remote path.
 * Only recorded ids (or matching [Announcement]s from unanswered creates) may be overwritten or deleted as placeholders.
 */
internal class UploadReservationStore(
    storeDir: Path,
    private val now: () -> Instant = Instant::now,
) {
    @Serializable
    data class Reservation(
        val itemId: String,
        val recordedAt: String,
        // Server `Date` header (whole seconds) at session create; null in older entries.
        val sessionServerTime: String? = null,
        val createdByEngine: Boolean = false,
    )

    @Serializable
    data class Announcement(
        val recordedAt: String,
        val serverTime: String,
        val created: String,
        val modified: String,
    )

    private val store = ResumeSessionStore(storeDir, Reservation.serializer(), fileName = FILE_NAME)
    private val announcements = ResumeSessionStore(storeDir, Announcement.serializer(), fileName = ANNOUNCEMENTS_FILE_NAME)

    // Existing open announcements stay intact because their response may never have arrived.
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

    // Require both serverTime and matching fileSystemInfo timestamps; clock alone cannot prove ownership.
    @Synchronized
    fun announced(
        remotePath: String,
        item: DriveItem,
    ): Boolean {
        val note = announcements.load()[remotePath]?.takeIf { fresh(it.recordedAt) } ?: return false
        val createdOnServer = instant(item.createdDateTime) ?: return false
        return !createdOnServer.isBefore(Instant.parse(note.serverTime)) &&
            wholeSecond(item.fileSystemInfo?.createdDateTime) == wholeSecond(note.created) &&
            wholeSecond(item.fileSystemInfo?.lastModifiedDateTime) == wholeSecond(note.modified)
    }

    private fun instant(text: String?): Instant? = text?.let { runCatching { Instant.parse(it) }.getOrNull() }

    private fun fresh(recordedAt: String): Boolean = Instant.parse(recordedAt).isAfter(now().minus(MAX_AGE))

    @Synchronized
    fun record(
        remotePath: String,
        itemId: String,
        sessionServerTime: Instant? = null,
        createdByEngine: Boolean = false,
    ) {
        val map = store.load().filterValues { fresh(it.recordedAt) }.toMutableMap()
        map[remotePath] = Reservation(itemId, now().toString(), sessionServerTime?.toString(), createdByEngine)
        store.replace(map)
        withdraw(remotePath)
    }

    @Synchronized
    fun holds(
        remotePath: String,
        itemId: String,
    ): Boolean {
        val reservation = store.load()[remotePath] ?: return false
        return reservation.itemId == itemId && fresh(reservation.recordedAt)
    }

    @Synchronized
    fun reserved(remotePath: String): Reservation? =
        store.load()[remotePath]?.takeIf { fresh(it.recordedAt) }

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

// Best-effort lookup of the empty item reserved by a newly created `fail` upload session.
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
