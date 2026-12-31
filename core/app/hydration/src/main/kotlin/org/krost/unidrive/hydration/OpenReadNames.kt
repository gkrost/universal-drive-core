package org.krost.unidrive.hydration

import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path

// The content id and etag an open_read reply names its bytes by, only where the cache file is the recorded version.


// As far as the row tells: hydrated, no unsynced edit, a cloud version, a file.
private fun SyncEntry.holdsRecordedVersion(): Boolean = isHydrated && editBase == null && remoteId != null && !isFolder

// The download that filled the copy recorded the name; a later change drops the copy or moves the bytes with it.
internal fun SyncEntry.copyContentId(): String? = remoteContentId.takeIf { holdsRecordedVersion() }

// The `etag` of the version the copy holds, which a client sends back as `base_etag`.
internal fun SyncEntry.copyEtag(): String? = writeToken.takeIf { holdsRecordedVersion() }

/**
 * A warm copy served, named as the recorded version unless it holds an edit, noted or not.
 */
internal fun MountEngine.servedWarm(
    entry: SyncEntry,
    cachePath: Path,
): MountEngine.HydratedCache =
    if (editedBehindTheRow(entry, cachePath)) {
        MountEngine.HydratedCache(cachePath, fetched = false)
    } else {
        MountEngine.HydratedCache(cachePath, fetched = false, contentId = entry.copyContentId(), etag = entry.copyEtag())
    }

/**
 * No names for a kept-local (excluded) copy. `size` is measured on the served file, the one number a client can size
 * the placeholder by.
 */
internal fun MountEngine.readReply(
    path: String,
    copy: MountEngine.HydratedCache,
): OpenResult.Ok {
    // Absent if the file is gone by now.
    val size = runCatching { Files.size(copy.path) }.getOrNull()
    if (isExcludedPath(path, false)) return OpenResult.Ok(copy.path, size = size)
    return OpenResult.Ok(copy.path, contentId = copy.contentId, etag = copy.etag, size = size)
}
