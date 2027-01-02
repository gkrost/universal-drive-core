package org.krost.unidrive.onedrive

import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter

private val abandonLog = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveAbandonedUpload")

/**
 * Cancels an abandoned upload's server session and deletes any leftover empty placeholder only when it matches
 * [UploadReservationStore], is still empty, is not older than the session's server clock (unless engine-created),
 * and deletes with `If-Match`. Transient errors propagate; terminal refusals leave the item in place.
 */
internal suspend fun GraphApiService.abandonNewUpload(remotePath: String) {
    discardStoredSession(remotePath)
    val reservation = uploadReservations.reserved(remotePath) ?: return
    val item =
        try {
            getItemByPath(remotePath)
        } catch (e: GraphApiException) {
            if (e.statusCode == 404) uploadReservations.release(remotePath)
            if (e.statusCode == 404 || isTerminalStatus(e.statusCode)) return
            throw e
        }
    val eTag = item.guardETag
    val placeholder = item.id == reservation.itemId && (reservation.createdByEngine || createdWithSession(item, reservation))
    if (!placeholder || !item.isProvenEmptyFile || eTag == null) {
        val reason =
            when {
                item.id != reservation.itemId -> "the item at the name is not the one the session reserved"
                !item.isProvenEmptyFile -> "the item is not known to be an empty file"
                reservation.sessionServerTime == null -> "the reservation has no server clock (an older build recorded it)"
                !placeholder -> "the item may predate the session"
                else -> "the item has no eTag"
            }
        abandonLog.info("The item an abandoned upload of {} may have reserved stays: {}", LogPath.of(remotePath), reason)
        return
    }
    try {
        deleteItem(item.id, eTag)
    } catch (e: GraphApiException) {
        if (!isTerminalStatus(e.statusCode)) throw e
        abandonLog.warn("The empty item an abandoned upload reserved at {} stays: its delete answered {}", LogPath.of(remotePath), e.statusCode)
        abandonLog.debug("The empty item an abandoned upload reserved at {} stays: its delete answered {}", remotePath, e.statusCode)
        return
    }
    uploadReservations.release(remotePath)
    abandonLog.info("Removed the empty item the abandoned upload of {} had reserved", LogPath.of(remotePath))
}

private fun createdWithSession(
    item: org.krost.unidrive.onedrive.model.DriveItem,
    reservation: UploadReservationStore.Reservation,
): Boolean {
    val reference = reservation.sessionServerTime?.let { runCatching { Instant.parse(it) }.getOrNull() } ?: return false
    val created = item.createdDateTime?.let { runCatching { Instant.parse(it) }.getOrNull() } ?: return false
    return !created.isBefore(reference)
}

internal fun serverTimeOf(dateHeader: String?): Instant? =
    dateHeader?.let { runCatching { ZonedDateTime.parse(it, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant() }.getOrNull() }

internal fun isTerminalStatus(status: Int): Boolean = status in 400..499 && status != 408 && status != 429
