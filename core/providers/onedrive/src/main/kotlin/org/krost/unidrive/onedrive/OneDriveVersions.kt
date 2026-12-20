package org.krost.unidrive.onedrive

import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpMethod
import io.ktor.http.encodeURLPathPart
import io.ktor.http.isSuccess
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.longOrNull
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.RemoteVersion
import org.krost.unidrive.UnidriveJson
import org.krost.unidrive.VersionRestoreOutcome
import java.time.Instant
import java.time.format.DateTimeParseException

// Graph lists a file's versions newest first, the first being the current content, and restoreVersion answers 204 with no
// item. The shapes are the documentation's; no live account has been called yet.
internal suspend fun listOneDriveVersions(
    api: GraphApiService,
    itemId: String,
): List<RemoteVersion> {
    val versions = ArrayList<RemoteVersion>()
    var next: String? = "${api.itemUrl(itemId)}/versions"
    while (next != null) {
        val response = api.sendThrottled(next, HttpMethod.Get)
        val body = response.bodyAsText()
        if (!response.status.isSuccess()) throw versionsFailure("List versions", response.status.value, body)
        val page = UnidriveJson.parseToJsonElement(body).jsonObject
        page["value"]?.jsonArray?.forEach { entry -> versions += entry.jsonObject.toVersion(current = versions.isEmpty()) }
        next = (page["@odata.nextLink"] as? JsonPrimitive)?.content
    }
    return versions
}

internal suspend fun restoreOneDriveVersion(
    api: GraphApiService,
    itemId: String,
    versionId: String,
    remotePath: String,
): VersionRestoreOutcome {
    val listed = listOneDriveVersions(api, itemId)
    if (listed.firstOrNull()?.id == versionId) return VersionRestoreOutcome.AlreadyCurrent
    if (listed.none { it.id == versionId }) return VersionRestoreOutcome.NotAVersion
    val url = "${api.itemUrl(itemId)}/versions/${versionId.encodeURLPathPart()}/restoreVersion"
    val response = api.sendThrottled(url, HttpMethod.Post)
    if (response.status.isSuccess()) return VersionRestoreOutcome.Restored(remotePath)
    if (response.status.value == HTTP_NOT_FOUND) return VersionRestoreOutcome.NotAVersion
    throw versionsFailure("Restore version", response.status.value, response.bodyAsText())
}

private fun JsonObject.toVersion(current: Boolean): RemoteVersion {
    val id = (this["id"] as? JsonPrimitive)?.content ?: throw GraphApiException("A version without an id", 0)
    val modified =
        (this["lastModifiedDateTime"] as? JsonPrimitive)?.content?.let {
            try {
                Instant.parse(it)
            } catch (_: DateTimeParseException) {
                null
            }
        }
    val size = (this["size"] as? JsonPrimitive)?.longOrNull
    val author =
        ((this["lastModifiedBy"] as? JsonObject)?.get("user") as? JsonObject)?.get("displayName")?.let { (it as? JsonPrimitive)?.content }
    return RemoteVersion(id = id, modified = modified, size = size, author = author, current = current)
}

private fun versionsFailure(
    what: String,
    status: Int,
    body: String,
): Exception =
    when (status) {
        HTTP_UNAUTHORIZED -> AuthenticationException("Authentication failed (401): ${what.lowercase()}")
        HTTP_NOT_FOUND -> RemoteItemNotFoundException("$what: the item is not found ($status)")
        else -> GraphApiException("$what failed: $status - ${body.take(ERROR_BODY_CAP)}", status)
    }

private const val HTTP_UNAUTHORIZED = 401
private const val HTTP_NOT_FOUND = 404
private const val ERROR_BODY_CAP = 300
