package org.krost.unidrive.onedrive

import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import java.time.Instant

/**
 * Sets the modification time on an item after its upload: one PATCH by id of `fileSystemInfo`, whose `lastModifiedDateTime`
 * the provider lists as the item's time. [ifMatchETag] is the eTag of the version the engine recorded; Graph's 412 becomes a
 * [RemoteConflictException], so a time change never lands on a version the engine has not seen. Answers the changed item.
 */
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

private const val PRECONDITION_FAILED = 412
