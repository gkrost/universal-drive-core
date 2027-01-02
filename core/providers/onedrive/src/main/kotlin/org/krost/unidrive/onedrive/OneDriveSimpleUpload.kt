package org.krost.unidrive.onedrive

import io.ktor.client.request.setBody
import org.krost.unidrive.http.UploadProgress
import org.krost.unidrive.http.progressTrackingFileBody
import java.nio.file.Path
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo

internal suspend fun GraphApiService.uploadSimple(
    remotePath: String,
    content: ByteArray,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    itemId: String? = null,
): DriveItem = uploadSimple(remotePath, content.size.toLong(), { setBody(content) }, fileSystemInfo, conflictBehavior, ifMatchETag, itemId)

@Suppress("LongParameterList")
internal suspend fun GraphApiService.uploadSimple(
    remotePath: String,
    localPath: Path,
    size: Long,
    fileSystemInfo: FileSystemInfo? = null,
    conflictBehavior: String = "replace",
    ifMatchETag: String? = null,
    itemId: String? = null,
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

@Suppress("LongParameterList")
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

@Suppress("LongParameterList")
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
