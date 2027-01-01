package org.krost.unidrive.onedrive

import io.ktor.client.statement.HttpResponse
import org.krost.unidrive.onedrive.model.UploadSession

// The upload session is gone or unusable (its chunk PUT or status probe answered 404/410, or it was discarded as stuck):
// the one failure uploadLargeFile answers with a fresh session.
class UploadSessionGoneException(
    message: String,
    statusCode: Int,
) : GraphApiException(message, statusCode)

internal const val UPLOAD_SESSION_CANCEL_TIMEOUT_MS = 30_000L

// Where an upload lands: [remotePath] names the file, [itemId] (when set) is the existing item it replaces in place,
// and [parentId] (when set) addresses the parent folder by id instead of path.
internal class UploadTarget(
    val remotePath: String,
    val itemId: String?,
    val parentId: String? = null,
)

internal sealed interface ChunkUploadResult {
    data class Response(val response: HttpResponse) : ChunkUploadResult

    data class Committed(val nextOffset: Long) : ChunkUploadResult

    // The session is gone after the final chunk's answer was lost; [failure] stands unless the item holds the bytes.
    data class GoneAfterLostAnswer(val failure: GraphApiException) : ChunkUploadResult
}

// How a chunk is retried after a failed try: the wait before the next one, and whether the session is probed first.
internal data class ChunkRetry(
    val waitMs: Long,
    val probe: Boolean,
)

internal sealed interface SessionProbeOutcome

internal sealed interface SessionProbe : SessionProbeOutcome {
    // The session is alive; its state names the offset to resume at.
    class Alive(
        val session: UploadSession,
    ) : SessionProbe

    // The server said the session is gone or unusable (404, 410, another 4xx, an unreadable answer). [gone]: it no longer
    // exists (404/410), so there is nothing to cancel.
    class Unusable(
        val reason: String,
        val gone: Boolean = false,
    ) : SessionProbe
}

// The probe broke off or met a 408/429/5xx; [failure] is thrown when the tries are spent, [waitMs] is the wait first.
internal class TransientProbe(
    val failure: Exception,
    val waitMs: Long,
) : SessionProbeOutcome

/**
 * Whether a stored session of the same local revision may be resumed by an upload that asks for [conflictBehavior] under
 * [ifMatchETag]: only when resuming cannot overwrite more than that upload allows.
 * - A `fail` session without a guard never overwrites anything, so it serves any upload of the same bytes.
 * - Any other session serves only the same behaviour under the same guard, so its creation's If-Match is never skipped.
 * - An entry without a recorded behaviour needs the same guard.
 */
internal fun mayResume(
    stored: UploadSessionStore.StoredSession,
    conflictBehavior: String,
    ifMatchETag: String?,
): Boolean =
    when (stored.conflictBehavior) {
        null -> stored.ifMatchETag == ifMatchETag
        "fail" -> stored.ifMatchETag == null || stored.ifMatchETag == ifMatchETag
        else -> stored.conflictBehavior == conflictBehavior && stored.ifMatchETag == ifMatchETag
    }
