package org.krost.unidrive.onedrive

import kotlinx.coroutines.delay
import kotlinx.serialization.SerializationException
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import org.slf4j.LoggerFactory
import java.io.IOException
import java.time.Instant

private val setTimesLog = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveSetTimes")

/** One PATCH of the item's time; a 412 for [ifMatchETag] is a [RemoteConflictException], so it never lands on a version the engine has not seen. */
internal suspend fun GraphApiService.patchModifiedTime(
    itemId: String,
    modified: Instant,
    ifMatchETag: String?,
): DriveItem =
    try {
        patchFileSystemInfo(itemId, FileSystemInfo(lastModifiedDateTime = modified.toString()), ifMatchETag)
    } catch (e: GraphApiException) {
        if (e.statusCode != PRECONDITION_FAILED) throw e
        throw RemoteConflictException("The item changed in OneDrive since its version was recorded", e, e.requestId)
    }

/**
 * Sets [times] on the item only while it holds the content [uploaded] names (#1849). The drive can move the eTag by itself,
 * so a 412 reads the item again; once another write is found the upload stands as its own answer named it.
 */
internal suspend fun GraphApiService.setTimesOfUpload(
    uploaded: DriveItem,
    itemId: String,
    times: FileSystemInfo,
): DriveItem {
    var current = uploaded
    repeat(TIME_TRIES) { tried ->
        if (tried > 0) {
            delay(TIME_RETRY_MS * (tried - 1))
            current = itemOrNull(itemId)?.takeIf { it.hasContentOf(uploaded) } ?: return uploaded.also {
                setTimesLog.info("itemId={} no longer holds the uploaded content, or could not be read: its time is left as it is", itemId)
            }
        }
        val eTag = current.guardETag ?: return current.also {
            setTimesLog.info("itemId={} has no eTag: its time is left as it is", itemId)
        }
        try {
            return patchFileSystemInfo(itemId, times, eTag)
        } catch (e: GraphApiException) {
            if (e.statusCode != PRECONDITION_FAILED) throw e
        }
    }
    setTimesLog.warn("itemId={} changed its version {} times in a row: the file's time was not set", itemId, TIME_TRIES)
    return current
}

private suspend fun GraphApiService.itemOrNull(itemId: String): DriveItem? =
    try {
        getItemById(itemId)
    } catch (_: GraphApiException) {
        null
    } catch (_: IOException) {
        null
    } catch (_: SerializationException) {
        null
    }

private fun DriveItem.hasContentOf(other: DriveItem): Boolean {
    val hash = file?.hashes?.quickXorHash?.takeIf { it.isNotBlank() }
    return hash != null && hash == other.file?.hashes?.quickXorHash?.takeIf { it.isNotBlank() } && size == other.size
}

private const val PRECONDITION_FAILED = 412
private const val TIME_TRIES = 3
private const val TIME_RETRY_MS = 500L
