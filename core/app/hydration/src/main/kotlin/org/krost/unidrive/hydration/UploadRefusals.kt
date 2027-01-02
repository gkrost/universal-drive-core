package org.krost.unidrive.hydration

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.createRefusedStamp
import org.krost.unidrive.sync.forgetCreateRefusedStamp
import org.krost.unidrive.telemetry.TransferHandle
import java.nio.file.Files
import java.nio.file.Path

/**
 * The upload's remembered refusals.
 *
 * - [errorOf] types a provider's permanent refusal (`parent_gone`, `plan_limit`, `shared_item_read_only`, space
 *   deferral, else the provider's text).
 * - [earlier] reads the refusal on the row: these bytes were refused before. `parent_gone` never expires; only a user's
 *   `history.retry` or a client's own retry ([clearOfClientRetry]) asks again.
 * - [refusalTerminal] ends a handle whose content is on record as refused, before any attempt.
 */
internal class UploadRefusals(private val impl: HydrationImpl) {

    // <cache mtime ms>|<cache size> of the bytes sent; null when the copy is gone.
    fun stampOf(cachePath: Path): String? =
        runCatching { "${Files.getLastModifiedTime(cachePath).toMillis()}|${Files.size(cachePath)}" }.getOrNull()

    fun errorOf(e: org.krost.unidrive.PermanentUploadFailureException): HydrationError =
        when (e) {
            is org.krost.unidrive.ParentGoneException -> HydrationError.ParentGone(e.parent)
            is org.krost.unidrive.PlanLimitException -> HydrationError.PlanLimit(e.detail)
            is org.krost.unidrive.SharedItemReadOnlyException -> HydrationError.SharedItemReadOnly
            is UploadDeferredForSpaceException -> HydrationError.SpaceDeferred(e.token)
            else -> HydrationError.Generic(e.message ?: "upload refused")
        }

    // The typed token again, else the stored text.
    fun storedErrorOf(reason: String): HydrationError =
        HydrationError.ParentGone.parse(reason)
            ?: HydrationError.PlanLimit.parse(reason)
            ?: HydrationError.SharedItemReadOnly.takeIf { reason == it.message }
            ?: HydrationError.SpaceDeferred.parse(reason)
            ?: HydrationError.Generic("refused earlier: $reason")

    // The reason these very cache bytes were refused.
    fun earlier(
        path: String,
        cachePath: Path,
        userRetry: Boolean = false,
    ): String? {
        val refusal = runCatching { impl.stateDb.uploadRefusal(path) }.getOrNull() ?: return null
        val stamp = stampOf(cachePath) ?: return null
        if (!refusal.startsWith("$stamp|")) return null
        val detail = refusal.substring(stamp.length + 1)
        // parent_gone is final whatever deadline the row carries.
        val reason = if ('|' in detail) detail.substringAfter('|') else detail
        if (HydrationError.ParentGone.parse(reason) != null) return if (userRetry) null else reason
        // The item stays in someone else's drive: never expires.
        if (reason == HydrationError.SHARED_ITEM_READ_ONLY_TOKEN) return if (userRetry) null else reason
        // Older refusals have no deadline: eligible once.
        val retryAt = detail.substringBefore('|').toLongOrNull() ?: return null
        return if (System.currentTimeMillis() < retryAt) reason else null
    }

    // A create that ended as `conflict` is final for these bytes under this name: only the client sends them again.
    fun createRefused(
        path: String,
        cachePath: Path,
    ): String? =
        impl.stateDb.createRefusedStamp(path)?.takeIf { it == stampOf(cachePath) }?.let { "conflict" }

    // A client's own retry (not a `recovery-` replay) is not answered from the refusal.
    fun clearOfClientRetry(
        path: String,
        handleId: String,
    ) {
        if (handleId.startsWith("recovery-")) return
        runCatching { impl.stateDb.clearUploadRefusal(path) }
        runCatching { impl.stateDb.forgetCreateRefusedStamp(path) }
    }

    // A client's own retry clears the refusal once it holds the slot (an earlier in-flight upload may record it after
    // open_write cleared); recovery replays keep it. Then `failed` goes out with the stored token and the returned
    // Completed ends the handle; no new history row. Null when nothing is on record.
    suspend fun refusalTerminal(
        path: String,
        cachePath: Path,
        handleId: String,
        tx: TransferHandle?,
    ): HydrationEvent.Completed? {
        clearOfClientRetry(path, handleId)
        val reason = earlier(path, cachePath, userRetry = handleId.startsWith("history-retry-")) ?: return null
        val err = storedErrorOf(reason)
        impl.stampingEvents.emit(HydrationEvent.Failed(path, err, retryScheduled = false))
        LogPath.info(impl.log, "upload of {} not attempted: the provider refused this content before ({})", LogPath.hashed(path), LogPath.atDebug(reason))
        tx?.finishRefused(reason, errorClass = "refused_earlier", message = reason, attempted = false, spaceReason = (err as? HydrationError.SpaceDeferred)?.message)
        return HydrationEvent.Completed(path = path, handleId = handleId, direction = HydrationEvent.Completed.Direction.UPLOAD, ok = false, error = err)
    }
}
