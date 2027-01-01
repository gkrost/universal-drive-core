package org.krost.unidrive.onedrive

import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpMethod
import io.ktor.http.contentType
import io.ktor.http.encodeURLPathPart
import io.ktor.http.isSuccess
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.UnidriveJson
import org.krost.unidrive.onedrive.model.DriveItem

/**
 * `POST /me/drive/items/{id}/restore` with `{}` (original path only). Documented for OneDrive Personal only;
 * other drive types and shared ids return [TrashRestoreOutcome.Unsupported].
 * Missing parent is matched by error code only, not message text.
 */
internal suspend fun restoreOneDriveTrashItem(
    api: GraphApiService,
    id: String,
): TrashRestoreOutcome {
    if (SharedItemId.isShared(id)) return TrashRestoreOutcome.Unsupported
    if (!api.getDrive().driveType.equals(PERSONAL_DRIVE, ignoreCase = true)) return TrashRestoreOutcome.Unsupported
    val response = api.sendThrottled("${api.driveBase}/items/${id.encodeURLPathPart()}/restore", HttpMethod.Post) {
        contentType(ContentType.Application.Json)
        setBody("{}")
    }
    if (response.status.isSuccess()) return TrashRestoreOutcome.Restored(restoredPath(response))
    val body = response.bodyAsText()
    return when {
        response.status.value == HTTP_UNAUTHORIZED -> throw AuthenticationException("Authentication failed (401): restore")
        namesMissingParent(body) -> TrashRestoreOutcome.ParentGone
        response.status.value == HTTP_NOT_FOUND -> TrashRestoreOutcome.NotInTrash
        response.status.value == HTTP_CONFLICT -> TrashRestoreOutcome.NameTaken
        else -> throw GraphApiException("Restore failed: ${response.status} - ${body.take(ERROR_BODY_CAP)}", response.status.value)
    }
}

@Suppress("TooGenericExceptionCaught", "SwallowedException")
private suspend fun restoredPath(response: HttpResponse): String? =
    try {
        val item = UnidriveJson.decodeFromString<DriveItem>(response.bodyAsText())
        val parent = item.parentReference?.decodedPath?.removePrefix("/drive/root:")
        val name = item.name
        if (name.isNullOrEmpty() || parent == null) null else (if (parent.isEmpty() || parent == "/") "" else parent) + "/" + name
    } catch (e: kotlinx.coroutines.CancellationException) {
        throw e
    } catch (e: Exception) {
        null
    }

private fun namesMissingParent(body: String): Boolean {
    val error =
        try {
            UnidriveJson.parseToJsonElement(body).jsonObject["error"] as? JsonObject
        } catch (_: kotlinx.serialization.SerializationException) {
            null
        } catch (_: IllegalArgumentException) {
            null
        } ?: return false
    val code = (error["code"] as? kotlinx.serialization.json.JsonPrimitive)?.content.orEmpty()
    return code.lowercase() in MISSING_PARENT_CODES
}

private val MISSING_PARENT_CODES = setOf("parentnotfound", "parentitemnotfound")

private const val PERSONAL_DRIVE = "personal"
private const val HTTP_UNAUTHORIZED = 401
private const val HTTP_NOT_FOUND = 404
private const val HTTP_CONFLICT = 409
private const val ERROR_BODY_CAP = 300
