package org.krost.unidrive.onedrive

import io.ktor.client.statement.HttpResponse
import org.krost.unidrive.onedrive.model.UploadSession

/** Raised when an upload session is gone/unusable (404/410 or stuck) so uploadLargeFile starts a fresh session. */
class UploadSessionGoneException(
    message: String,
    statusCode: Int,
) : GraphApiException(message, statusCode)

internal const val UPLOAD_SESSION_CANCEL_TIMEOUT_MS = 30_000L

internal class UploadTarget(
    val remotePath: String,
    val itemId: String?,
    val parentId: String? = null,
)

internal sealed interface ChunkUploadResult {
    data class Response(val response: HttpResponse) : ChunkUploadResult

    data class Committed(val nextOffset: Long) : ChunkUploadResult

    data class GoneAfterLostAnswer(val failure: GraphApiException) : ChunkUploadResult
}

internal data class ChunkRetry(
    val waitMs: Long,
    val probe: Boolean,
)

internal sealed interface SessionProbeOutcome

internal sealed interface SessionProbe : SessionProbeOutcome {
    class Alive(
        val session: UploadSession,
    ) : SessionProbe

    class Unusable(
        val reason: String,
        val gone: Boolean = false,
    ) : SessionProbe
}

internal class TransientProbe(
    val failure: Exception,
    val waitMs: Long,
) : SessionProbeOutcome

/**
 * True when resuming [stored] cannot overwrite more than allowed by [conflictBehavior] and [ifMatchETag].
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
