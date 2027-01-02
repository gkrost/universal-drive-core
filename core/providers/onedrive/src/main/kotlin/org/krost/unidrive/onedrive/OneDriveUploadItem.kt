package org.krost.unidrive.onedrive

import io.ktor.client.request.header
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.contentType
import kotlinx.coroutines.delay
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import org.krost.unidrive.onedrive.model.DriveItem
import org.krost.unidrive.onedrive.model.FileSystemInfo
import org.slf4j.LoggerFactory
import java.time.Instant
import java.time.temporal.ChronoUnit

private val uploadItemLog = LoggerFactory.getLogger("org.krost.unidrive.onedrive.OneDriveUploadItem")

private const val SESSION_TRIES = 3
private const val SESSION_RETRY_MS = 500L

/**
 * A chunked create makes its empty item itself, to have its id, and opens the session on that. A lost answer leaves an item
 * with the file times asked for here, which [UploadReservationStore.announced] recognises it by: OneDrive Personal keeps them
 * to the second but ignores those of a session (measured 2026-12-28). Null when the drive refuses (a taken name, a missing
 * parent): a `fail` session decides then.
 */
internal suspend fun GraphApiService.createUploadItem(
    remotePath: String,
    fileSystemInfo: FileSystemInfo?,
    parentId: String? = null,
): DriveItem? {
    val times = fileSystemInfo?.wholeSeconds()
    val announced = uploadReservations.announce(remotePath, serverClock.now(), times)
    val clean = remotePath.trim('/')
    val parent = clean.substringBeforeLast('/', "")
    val url =
        when {
            parentId != null -> "${itemUrl(parentId)}/children"
            parent.isEmpty() -> "$driveBase/root/children"
            else -> "$driveBase/root:/${encodePath(parent)}:/children"
        }
    val body =
        buildJsonObject {
            put("name", clean.substringAfterLast('/'))
            putJsonObject("file") {}
            put("@microsoft.graph.conflictBehavior", "fail")
            putTimes(times)
        }
    val response =
        sendThrottled(url, HttpMethod.Post) {
            contentType(ContentType.Application.Json)
            setBody(body.toString())
        }
    if (isTerminalStatus(response.status.value)) {
        if (announced) uploadReservations.withdraw(remotePath)
        uploadItemLog.debug("The empty item of the upload of {} was refused ({}); asking for a session by path", remotePath, response.status)
        return null
    }
    requireSuccess(response, "Create upload item")
    val item =
        try {
            json.decodeFromString<DriveItem>(response.bodyAsText())
        } catch (_: SerializationException) {
            return null
        }
    uploadReservations.record(remotePath, item.id, serverTimeOf(response.headers[HttpHeaders.Date]), createdByEngine = true)
    return item
}

// The file times come after the answer to [createUploadItem], under a new eTag: the guard is a read-back's. An item with bytes is a
// 412, and so is one whose answers never prove it empty or name no eTag: no session is opened on it.
internal suspend fun GraphApiService.requestSessionOfOwnItem(
    remotePath: String,
    itemId: String,
    fileSystemInfo: FileSystemInfo?,
): HttpResponse {
    var response: HttpResponse?
    var tries = 0
    do {
        if (tries > 0) delay(SESSION_RETRY_MS * tries)
        val item = getItemById(itemId)
        if (item.size != 0L) throw GraphApiException("The empty item of the upload of '$remotePath' was written to meanwhile", 412)
        val eTag = item.guardETag?.takeIf { item.isProvenEmptyFile }
        response = eTag?.let { requestUploadSession(UploadTarget(remotePath, itemId), "replace", it, fileSystemInfo) }
        tries++
    } while ((response == null || response.status.value == 412) && tries < SESSION_TRIES)
    if (response == null) throw GraphApiException("The item of the upload of '$remotePath' could not be read as an empty file with an eTag", 412)
    if (response.status.value != 412 && isTerminalStatus(response.status.value)) dropOwnEmptyItem(remotePath)
    return response
}

internal fun plannedGuard(
    ifMatchETag: String?,
    remotePath: String,
): String? = ifMatchETag?.ifBlank { throw GraphApiException("The recorded eTag of '$remotePath' is blank: its replace or delete would be unguarded") }

internal suspend fun GraphApiService.requestUploadSession(
    target: UploadTarget,
    conflictBehavior: String,
    ifMatchETag: String?,
    fileSystemInfo: FileSystemInfo?,
): HttpResponse {
    check(target.itemId == null || !ifMatchETag.isNullOrBlank()) { "An upload session on an existing item needs an If-Match" }
    val body =
        buildJsonObject {
            putJsonObject("item") {
                put("@microsoft.graph.conflictBehavior", conflictBehavior)
                // No item.fileSize: OneDrive Personal answers it with 400 (measured 2026-11-22). A full drive is a chunk's 507.
                putTimes(fileSystemInfo)
            }
        }
    val item =
        when {
            target.itemId != null -> itemUrl(target.itemId)
            target.parentId != null -> "${itemUrl(target.parentId)}:/${encodePath(target.remotePath.substringAfterLast('/'))}:"
            else -> "$driveBase/root:/${encodePath(target.remotePath.removePrefix("/"))}:"
        }
    return sendThrottled("$item/createUploadSession", HttpMethod.Post) {
        contentType(ContentType.Application.Json)
        // A change of the item since the caller saw it is a 412 here instead of a silent overwrite; null opts out (a new file).
        if (ifMatchETag != null) header(HttpHeaders.IfMatch, ifMatchETag)
        setBody(body.toString())
    }
}

// For an upload the drive refused for good. Best effort: what stays is completed into by the next create of the file.
internal suspend fun GraphApiService.dropOwnEmptyItem(remotePath: String) {
    if (uploadReservations.reserved(remotePath)?.createdByEngine != true) return
    try {
        abandonNewUpload(remotePath)
    } catch (e: GraphApiException) {
        uploadItemLog.debug("The empty item of the refused upload of {} stays ({})", remotePath, e.message)
    } catch (e: java.io.IOException) {
        uploadItemLog.debug("The empty item of the refused upload of {} stays ({})", remotePath, e.message)
    }
}

private fun JsonObjectBuilder.putTimes(times: FileSystemInfo?) {
    if (times == null) return
    putJsonObject("fileSystemInfo") {
        times.createdDateTime?.let { put("createdDateTime", it) }
        times.lastModifiedDateTime?.let { put("lastModifiedDateTime", it) }
    }
}

private fun FileSystemInfo.wholeSeconds() = copy(createdDateTime = wholeSecond(createdDateTime), lastModifiedDateTime = wholeSecond(lastModifiedDateTime))

internal fun wholeSecond(time: String?): String? =
    time?.let { runCatching { Instant.parse(it).truncatedTo(ChronoUnit.SECONDS).toString() }.getOrNull() }
