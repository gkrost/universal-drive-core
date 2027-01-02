package org.krost.unidrive.onedrive

import io.ktor.client.request.setBody
import org.krost.unidrive.http.UploadProgress
import org.krost.unidrive.http.progressTrackingFileBody
import java.nio.file.Path
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo

// The simple (PUT .../content) upload bodies. `setRequestBody` runs once per send attempt (401 refresh, throttle retry):
// a consumed body is never reused.

internal suspend fun GraphApiService.uploadSimple(
    remotePath: String,
    content: ByteArray,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    // The existing item to replace in place, when the upload is an update addressed by id (see [SharedItemId]).
    itemId: String? = null,
): DriveItem = uploadSimple(remotePath, content.size.toLong(), { setBody(content) }, fileSystemInfo, conflictBehavior, ifMatchETag, itemId)

/** The simple upload of [localPath] ([size] bytes), streamed with an explicit Content-Length, not read whole into one array. */
@Suppress("LongParameterList") // the upload's facts and the body's opener; a record for them would only move the list
internal suspend fun GraphApiService.uploadSimple(
    remotePath: String,
    localPath: Path,
    size: Long,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    itemId: String? = null,
    // How the body gets at the file, opened when the body is written: a caller whose file can be locked retries the open itself.
    open: () -> java.io.InputStream = { java.nio.file.Files.newInputStream(localPath) },
): DriveItem =
    uploadSimple(
        remotePath,
        size,
        { setBody(progressTrackingFileBody(localPath, size, UploadProgress(size), open = open)) },
        fileSystemInfo,
        conflictBehavior,
        ifMatchETag,
        itemId,
    )

/** The simple upload of the bytes of [source]; each send attempt reads it from the start through [open]. */
@Suppress("LongParameterList") // the upload's facts and the body's opener, as above
internal suspend fun GraphApiService.uploadSimpleFrom(
    remotePath: String,
    source: org.krost.unidrive.UploadSource,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    itemId: String? = null,
    parentId: String? = null,
    open: () -> java.io.InputStream = { source.open(0) },
): DriveItem =
    uploadSimple(
        remotePath,
        source.length,
        { setBody(org.krost.unidrive.http.progressTrackingSourceBody(source, UploadProgress(source.length), open = open)) },
        fileSystemInfo,
        conflictBehavior,
        ifMatchETag,
        itemId,
        parentId,
    )

@Suppress("LongParameterList") // the upload's facts, as on uploadLargeFileFrom
internal suspend fun GraphApiService.uploadLargeFile(
    localPath: Path,
    remotePath: String,
    onProgress: ((Long, Long) -> Unit)? = null,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    itemId: String? = null,
): DriveItem =
    uploadLargeFileFrom(
        kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) { org.krost.unidrive.PathUploadSource(localPath) },
        remotePath,
        onProgress,
        fileSystemInfo,
        conflictBehavior,
        ifMatchETag,
        itemId,
    )
