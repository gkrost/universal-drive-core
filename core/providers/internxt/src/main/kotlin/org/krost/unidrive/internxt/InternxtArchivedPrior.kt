package org.krost.unidrive.internxt

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.krost.unidrive.internxt.model.InternxtFile
import java.nio.file.Path

// A keep_overwritten replace is a rename (the archive) then a create; the rename is recorded in the tombstone so a
// failed create's retry knows it happened.

/** True when the tombstone of [localPath] says the file [existingRemoteId] was archived by an earlier attempt. */
internal fun UploadTombstoneStore.archivedPriorBefore(
    localPath: Path,
    existingRemoteId: String?,
): Boolean = archivedPriorBefore(localPath.toAbsolutePath().toString(), existingRemoteId)

/** By the tombstone's key: the absolute path, or a stream source's one-off key. */
internal fun UploadTombstoneStore.archivedPriorBefore(
    localKey: String,
    existingRemoteId: String?,
): Boolean =
    existingRemoteId != null &&
        read(UploadTombstoneStore.pathHash(localKey))?.archivedPriorId == existingRemoteId

/** [tomb] marked as having archived [existingRemoteId], written to its sidecar. */
internal suspend fun UploadTombstoneStore.recordArchive(
    pathHash: String,
    tomb: UploadTombstone,
    existingRemoteId: String,
): UploadTombstone {
    val marked = tomb.copy(archivedPriorId = existingRemoteId)
    withContext(Dispatchers.IO) { write(pathHash, marked) }
    return marked
}

/**
 * The archive of an empty file's replace: skipped when an earlier attempt's marker says the rename landed, else token
 * check, rename and a marker-only tombstone (nothing to resume). True when the file is archived.
 */
@Suppress("LongParameterList")
internal suspend fun UploadTombstoneStore.archiveForEmptyReplace(
    localKey: String,
    bucket: String,
    folderUuid: String,
    plainName: String,
    ext: String?,
    localMtime: java.time.Instant,
    existingRemoteId: String,
    keepOverwritten: Boolean,
    checkToken: suspend () -> Unit,
    rename: suspend () -> Boolean,
): Boolean {
    if (archivedPriorBefore(localKey, existingRemoteId)) return true
    checkToken()
    if (!keepOverwritten || !rename()) return false
    val absolute = localKey
    val now = System.currentTimeMillis()
    val marker =
        UploadTombstone(
            localPath = absolute,
            localMtimeMillis = localMtime.toEpochMilli(),
            localSize = 0L,
            bucket = bucket,
            folderUuid = folderUuid,
            plainName = plainName,
            ext = ext,
            indexBytesHex = "",
            existingRemoteId = existingRemoteId,
            stage = UploadTombstone.Stage.ENCRYPTING,
            startedAtMillis = now,
            tombstoneWrittenAtMillis = now,
            archivedPriorId = existingRemoteId,
        )
    withContext(Dispatchers.IO) { write(UploadTombstoneStore.pathHash(absolute), marker) }
    return true
}

/**
 * The create of an empty file after the archive. A create that landed earlier (answer lost) makes the retry answer 409:
 * an empty live file of the name is that create and is adopted; anything else is a real clash.
 */
internal suspend fun createOrAdoptLandedEmpty(
    create: suspend () -> InternxtFile,
    find: suspend () -> InternxtFile?,
): InternxtFile =
    try {
        create()
    } catch (e: InternxtApiException) {
        if (e.statusCode != 409) throw e
        find()?.takeIf { (it.size?.toLongOrNull() ?: -1L) == 0L } ?: throw e
    }

/** The upload source of the file [localPath]; a file that vanished between scan and upload takes its tombstone with it. */
internal suspend fun UploadTombstoneStore.sourceOrDiscard(localPath: Path): org.krost.unidrive.UploadSource =
    try {
        withContext(Dispatchers.IO) { org.krost.unidrive.PathUploadSource(localPath) }
    } catch (e: java.nio.file.NoSuchFileException) {
        withContext(Dispatchers.IO) { discard(UploadTombstoneStore.pathHash(localPath.toAbsolutePath().toString())) }
        throw e
    }
