package org.krost.unidrive.onedrive

import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.RemoteNotAFolderException
import org.krost.unidrive.UnidriveJson

// Graph answers the children URL of a non-folder with HTTP 422 and the error code `notSupported`, its JSON body folded into
// the message. The code is read from the parsed error object, never from the sentence beside it.
internal fun GraphApiException.asNotAFolder(path: String): RemoteNotAFolderException? =
    if (statusCode == HTTP_UNPROCESSABLE_ENTITY && graphErrorCode() == GRAPH_NOT_SUPPORTED) {
        RemoteNotAFolderException("Not a folder on OneDrive: $path (HTTP 422 $GRAPH_NOT_SUPPORTED)", this, requestId, statusCode)
    } else {
        null
    }

private fun GraphApiException.graphErrorCode(): String? {
    val text = message ?: return null
    val start = text.indexOf('{').takeIf { it >= 0 } ?: return null
    val error =
        try {
            UnidriveJson.parseToJsonElement(text.substring(start)).jsonObject["error"] as? JsonObject
        } catch (_: SerializationException) {
            null
        } catch (_: IllegalArgumentException) {
            null
        }
    return (error?.get("code") as? JsonPrimitive)?.content
}

private const val HTTP_UNPROCESSABLE_ENTITY = 422
private const val GRAPH_NOT_SUPPORTED = "notSupported"
