package org.krost.unidrive.onedrive

import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter

private val abandonLog = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveAbandonedUpload")

/**
 * gkrost/universal-drive-core#1385: the upload of the new file at [remotePath] is given up for good (the mount deletes its
 * never-uploaded row). A cancelled upload keeps its session for a resume, and on OneDrive Personal a `fail` session has created
 * an empty item at the name (#69), so the cloud would keep an empty file that no row names.
 *
 * The stored session is cancelled on the server; its record goes only once the server acknowledged that, so a failed cancel
 * is thrown and asked again. The cancel also removes the session's empty item (#69, measured on a test account). An item still
 * there (the cancel failed, the session had expired or was lost) is deleted only when all of this holds:
 * - its id is the one this profile's session reserved ([UploadReservationStore]);
 * - the engine created it itself (#1672), or the item is no older than the server's clock at the session create on record: one that
 *   may predate the session (an account let the `fail` create through over an existing file, or another client was first) is someone's;
 * - it is still an empty file: one that holds bytes (the upload's own final chunk landed after all, or another client wrote into
 *   it) is a file;
 * - and the delete carries the eTag it was seen with, so one that changed since the lookup (a 412) stays.
 * A transient failure is thrown, so the caller keeps its row and asks again; a terminal refusal is logged and the item stays, so
 * that a refusal a retry cannot change never makes the local file undeletable.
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
    val emptyFile = !item.isFolder && item.file != null && item.size == 0L
    val placeholder = item.id == reservation.itemId && (reservation.createdByEngine || createdWithSession(item, reservation))
    if (!placeholder || !emptyFile || item.eTag == null) {
        val reason =
            when {
                item.id != reservation.itemId -> "the item at the name is not the one the session reserved"
                !emptyFile -> "the item is not an empty file"
                reservation.sessionServerTime == null -> "the reservation has no server clock (an older build recorded it)"
                !placeholder -> "the item may predate the session"
                else -> "the item has no eTag"
            }
        abandonLog.info("The item an abandoned upload of {} may have reserved stays: {}", LogPath.of(remotePath), reason)
        return
    }
    try {
        deleteItem(item.id, item.eTag)
    } catch (e: GraphApiException) {
        if (!isTerminalStatus(e.statusCode)) throw e
        abandonLog.warn("The empty item an abandoned upload reserved at {} stays: its delete answered {}", LogPath.of(remotePath), e.statusCode)
        abandonLog.debug("The empty item an abandoned upload reserved at {} stays: its delete answered {}", remotePath, e.statusCode)
        return
    }
    uploadReservations.release(remotePath)
    abandonLog.info("Removed the empty item the abandoned upload of {} had reserved", LogPath.of(remotePath))
}

// The item was created at or after the server's clock at its session's create. No clock on record (an older reservation) or no
// creation time on the item: it may predate the session.
private fun createdWithSession(
    item: org.krost.unidrive.onedrive.model.DriveItem,
    reservation: UploadReservationStore.Reservation,
): Boolean {
    val reference = reservation.sessionServerTime?.let { runCatching { Instant.parse(it) }.getOrNull() } ?: return false
    val created = item.createdDateTime?.let { runCatching { Instant.parse(it) }.getOrNull() } ?: return false
    return !created.isBefore(reference)
}

// The server's clock from an answer's `Date` header (RFC 1123, whole seconds), null when there is none or it does not parse.
internal fun serverTimeOf(dateHeader: String?): Instant? =
    dateHeader?.let { runCatching { ZonedDateTime.parse(it, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant() }.getOrNull() }

// A 4xx that asking again cannot change (408 and 429 can): 412 among them, the item changed since it was seen.
internal fun isTerminalStatus(status: Int): Boolean = status in 400..499 && status != 408 && status != 429
