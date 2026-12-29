package org.krost.unidrive.internxt

import org.krost.unidrive.ProviderException
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus

// The finishUpload idempotency types and the commit-recovery helpers around commitWithRetry, kept out of
// InternxtProvider (size ratchet, #534).

// Internxt finishUpload idempotency: reconcile after HTTP-409 MissingUploadsError
// rather than re-finishing blindly. A network drop after server-side commit but
// before client reads the response will surface as 409 on retry; the original
// commit landed and a second finish would orphan the first BucketEntry. This
// helper detects that case, lists the parent folder, and matches by
// (plainName, type, size, recency) to recover the original fileId.
//
// Window is 5 minutes from [startedAt] (the upload's stage-1 timestamp), wide
// enough to absorb retry ladders without colliding with stale same-name entries.
// If no entry matches after the bounded reconcile, the session has no shards
// left to finish. Refuse the upload so hydration releases its slot and persists
// the current content's refusal stamp instead of replaying that session.
//
// Provider call site is responsible for fresh-indexBytes pipeline retry on hard
// failure (the IV-pinning constraint forbids holding stale indexBytes across a
// re-encrypt). This helper holds the bridge-side identity stable across the
// reconcile probe — same indexHex/hashHex/shardUuid means the reconciled
// BucketEntry decrypts with the same key/iv as the original attempt.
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

// gkrost/unidrive-cli#134: the wait before the second look at an upload parent the first walk did not find.
internal const val PARENT_RELIST_DELAY_MS: Long = 2_000L

// True only for the IOException class that proves the request reached the server
// and a response began before the connection dropped — i.e. the body was lost in
// transit, not the request. Reconciling-by-name is sound here because the server
// may have committed our entry. A pre-commit failure (connect refused/reset,
// connect timeout) carries no such proof and must NOT adopt a same-name listing
// entry — a coincidental recent same-name/size remote file would be wrongly
// claimed as ours. Keyed on the truncation marker the bridge emits + the parse
// failure Ktor raises when a response is cut mid-body (verified against the live
// "server prematurely closed the connection" class this fix targets).
internal fun isLostResponse(e: java.io.IOException): Boolean {
    val msg = (e.message ?: "").lowercase()
    return msg.contains("prematurely closed") ||
        msg.contains("failed to parse http response") ||
        msg.contains("premature end") ||
        msg.contains("connection closed prematurely") ||
        msg.contains("unexpected end of stream")
}

// List [folderUuid] and match a just-committed bucket entry by
// (plainName, type, size, recency-window). Shared by both finishUpload recovery
// paths — a 409 MissingUploadsError and a lost/truncated response surface the
// same question ("did the commit land server-side?") and answer it identically.
// A NotFoundWithNameMatch (a stale same-name entry that fails size/window) gets
// one bounded re-list to absorb the bridge's eventual-consistency window.
// Listing failures propagate to the caller, which maps them to its own error.
// The callers pass the result through [verifyBridgeIndex] before adopting anything (#450).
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

// gkrost/unidrive-cli#450: a listed row is adopted only when its bridge object carries
// [indexHex], the per-upload index this attempt finished with. The listing is the Drive
// folder, and a Drive row only appears after createFile/replaceFile, which run after
// commitWithRetry returns: a name/type/size/window match alone is, in the same attempt,
// another upload of the same file (an earlier save), and adopting it would point the file
// back at that save's ciphertext; the run would report success.
//
// Keeps a Found/FoundDisambiguated only for the candidate whose bridge index is [indexHex]
// (the youngest first, then its siblings); otherwise NotFoundWithNameMatch, which both callers
// treat as "nothing of ours landed". The index is 32 random bytes drawn per upload, so a match
// identifies our commit and nothing else. A failed bridge lookup counts as no match: adopting
// an unproven row can silently revert an edit, while not adopting costs at most a retry or one
// fresh upload session (the lost-response path re-throws, the 409 path refuses the exhausted
// session and the caller starts one fresh session).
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
        // A body that does not decode (kotlinx SerializationException is one) proves nothing either.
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
