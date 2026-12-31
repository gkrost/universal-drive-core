package org.krost.unidrive.internxt

import org.krost.unidrive.ProviderException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus

// The finishUpload idempotency types and the commit-recovery helpers around commitWithRetry.

// A drop after the server committed but before the client read the answer surfaces as 409 MissingUploadsError on retry. A
// second finish would orphan the first BucketEntry, so the parent is listed and matched by (plainName, type, size,
// recency) to recover the fileId. The window is 5 minutes before [startedAt]: wide enough for retry ladders without
// taking stale same-name entries. With no match the session has no shards left to finish: the upload is refused, so
// hydration releases its slot and stamps the refusal instead of replaying the session.
//
// The same indexHex, hashHex and shardUuid are held across the probe, so the reconciled entry decrypts with the original
// key and iv. A hard failure restarts with fresh indexBytes: stale ones must not be reused for a re-encrypt.
internal sealed class ReconcileResult {
    data class Found(val bucketEntry: org.krost.unidrive.internxt.model.BucketEntry) : ReconcileResult()

    data class FoundDisambiguated(
        val bucketEntry: org.krost.unidrive.internxt.model.BucketEntry,
        val siblingFileIds: List<String>,
    ) : ReconcileResult()

    data object NotFoundNoNameMatch : ReconcileResult()

    data object NotFoundWithNameMatch : ReconcileResult()
}

internal val finishUploadLog = org.slf4j.LoggerFactory.getLogger("org.krost.unidrive.internxt.FinishUploadIdempotency")

internal const val RECONCILE_WINDOW_MS: Long = 5L * 60 * 1000

internal const val RECONCILE_RELIST_DELAY_MS: Long = 2_000L

// The wait before the second look at an upload parent the first walk did not find.
internal const val PARENT_RELIST_DELAY_MS: Long = 2_000L

// True only for an IOException that proves the request arrived and a response began (the response body was lost, not the
// request), so the server may have committed. A pre-commit failure (refused, reset, connect timeout) must not adopt a
// same-name listing entry, which could be a coincidental remote file. Matched by message.
internal fun isLostResponse(e: java.io.IOException): Boolean {
    val msg = (e.message ?: "").lowercase()
    return msg.contains("prematurely closed") ||
        msg.contains("failed to parse http response") ||
        msg.contains("premature end") ||
        msg.contains("connection closed prematurely") ||
        msg.contains("unexpected end of stream")
}

// Lists [folderUuid] and matches the committed entry, for the 409 and the lost response alike. A stale same-name entry
// gets one re-list after a delay (the listing lags). Listing failures propagate. Callers pass the result through
// [verifyBridgeIndex] before adopting.
internal suspend fun reconcileLandedEntry(
    api: InternxtApiService,
    folderUuid: String,
    plainName: String,
    ext: String?,
    fileSize: Long,
    startedAt: java.time.Instant,
): ReconcileResult {
    val window = startedAt.minusMillis(RECONCILE_WINDOW_MS)
    val listing = api.getFolderContents(folderUuid)
    val reconciled = pickReconcileCandidate(listing, plainName, ext, fileSize, window)
    if (reconciled !is ReconcileResult.NotFoundWithNameMatch) return reconciled
    kotlinx.coroutines.delay(RECONCILE_RELIST_DELAY_MS)
    val relisted = api.getFolderContents(folderUuid)
    return pickReconcileCandidate(relisted, plainName, ext, fileSize, window)
}

// A listed row is adopted only when its bridge object carries [indexHex], this attempt's index (32 random bytes per
// upload). A Drive row appears only after createFile/replaceFile, which follow commitWithRetry, so a name, type, size
// and window match can be an earlier save of the same file: adopting it would point the file back at old ciphertext and
// report success. The youngest candidate is tried first, then its siblings. A failed lookup counts as no match: not
// adopting costs a retry or one fresh session, adopting unproven can silently revert an edit.
internal suspend fun verifyBridgeIndex(
    api: InternxtApiService,
    bucket: String,
    indexHex: String,
    reconciled: ReconcileResult,
): ReconcileResult {
    val chosen =
        when (reconciled) {
            is ReconcileResult.Found -> reconciled.bucketEntry
            is ReconcileResult.FoundDisambiguated -> reconciled.bucketEntry
            ReconcileResult.NotFoundNoNameMatch, ReconcileResult.NotFoundWithNameMatch -> return reconciled
        }
    val siblings = (reconciled as? ReconcileResult.FoundDisambiguated)?.siblingFileIds.orEmpty()
    if (bridgeIndexIs(api, bucket, chosen.id, indexHex)) return reconciled
    val ours = siblings.firstOrNull { bridgeIndexIs(api, bucket, it, indexHex) }
    if (ours != null) {
        finishUploadLog.warn(
            "reconcile: the youngest candidate {} is another upload; adopting sibling fileId={} whose bridge index is ours",
            chosen.id,
            ours,
        )
        return ReconcileResult.Found(
            org.krost.unidrive.internxt.model.BucketEntry(id = ours, index = indexHex, bucket = bucket),
        )
    }
    finishUploadLog.warn(
        "reconcile: no candidate among {} carries this upload's bridge index; not adopting another upload's entry",
        listOf(chosen.id) + siblings,
    )
    return ReconcileResult.NotFoundWithNameMatch
}

private suspend fun bridgeIndexIs(
    api: InternxtApiService,
    bucket: String,
    fileId: String,
    indexHex: String,
): Boolean =
    try {
        val info = api.getBridgeFileInfo(bucket, fileId)
        info.id == fileId && info.index.equals(indexHex, ignoreCase = true)
    } catch (e: InternxtApiException) {
        bridgeLookupFailed(fileId, e)
    } catch (e: java.io.IOException) {
        bridgeLookupFailed(fileId, e)
    } catch (e: IllegalArgumentException) {
                // An undecodable body proves nothing either.
        bridgeLookupFailed(fileId, e)
    }

private fun bridgeLookupFailed(
    fileId: String,
    e: Exception,
): Boolean {
    LogPath.warn(
        finishUploadLog,
        "reconcile: bridge info for candidate fileId={} failed ({}: {}); not adopting it",
        fileId,
        e.nameAndStatus(),
        LogPath.atDebug(e.message),
    )
    return false
}

/** A 409 with no landed Drive entry means this Bridge session is exhausted; the caller may start one fresh session. */
internal class MissingUploadSessionException(
    message: String,
    cause: Throwable,
    requestId: String?,
) : org.krost.unidrive.PermanentUploadFailureException(message, cause, requestId)

/** A part PUT the storage layer answered 403: the session's presigned URLs are dead (expired signature). A fresh session can re-put. */
internal class PresignedUrlsDeadException(
    message: String,
    cause: Throwable,
) : ProviderException(message, cause)

internal fun isMissingUploadsError(e: InternxtApiException): Boolean =
    e.statusCode == 409 &&
        e.message?.let { it.contains("MissingUploadsError") || it.contains("Missing uploads") } == true
