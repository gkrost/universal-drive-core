package org.krost.unidrive.hydration

import org.krost.unidrive.io.LogPath
import org.krost.unidrive.telemetry.TransferHandle
import java.nio.file.Files
import java.nio.file.Path

/**
 * The upload's remembered refusals (archive#493) of one [HydrationImpl], kept beside it so the hydration
 * layer's largest file stays within its size-ratchet baseline (the [HistoryRetryRounds] precedent).
 *
 * - [errorOf] types a provider's permanent refusal of the request: `parent_gone` for a folder its walk
 *   proved gone (archive#580), `plan_limit` for an upload the plan does not allow (gkrost/unidrive-cli#145),
 *   `shared_item_read_only` for an item in another drive (gkrost/universal-drive-core#1588),
 *   a typed space deferral, else the provider's own text.
 * - [earlier] reads the refusal remembered on the row: the provider refused exactly these bytes before,
 *   and asking again would be refused again (gkrost/unidrive-cli#951). A parent_gone refusal holds for
 *   every offer of the engine (a start's replay, a backoff round, a resume) and never expires; only a
 *   retry by the user ([userRetry], `history.retry`) or a client's own retry ([clearOfClientRetry],
 *   which clears the stamp) asks again.
 * - [refusalTerminal] answers a run that met such a refusal before its first attempt: the stored token
 *   goes out as `failed`, the refusal stays the row it already has (gkrost/unidrive-cli#134), and the
 *   returned Completed ends the handle.
 */
internal class UploadRefusals(private val impl: HydrationImpl) {

    // <cache mtime ms>|<cache size> of the bytes an upload sends; null when the cache copy is gone.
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

    // The error of a refusal remembered on the row ([earlier]): its typed token again, else the stored text.
    fun storedErrorOf(reason: String): HydrationError =
        HydrationError.ParentGone.parse(reason)
            ?: HydrationError.PlanLimit.parse(reason)
            ?: HydrationError.SharedItemReadOnly.takeIf { reason == it.message }
            ?: HydrationError.SpaceDeferred.parse(reason)
            ?: HydrationError.Generic("refused earlier: $reason")

    // The reason the provider refused this path's upload, when the refusal was for exactly the content the cache holds now.
    fun earlier(
        path: String,
        cachePath: Path,
        userRetry: Boolean = false,
    ): String? {
        val refusal = runCatching { impl.stateDb.uploadRefusal(path) }.getOrNull() ?: return null
        val stamp = stampOf(cachePath) ?: return null
        if (!refusal.startsWith("$stamp|")) return null
        val detail = refusal.substring(stamp.length + 1)
        // gkrost/unidrive-cli#962: a parent_gone refusal is final whatever deadline the row carries (a 6 h one, or none:
        // `<stamp>|parent_gone: /dir`), so the deadline parse below cannot make it eligible once after upgrade.
        val reason = if ('|' in detail) detail.substringAfter('|') else detail
        if (HydrationError.ParentGone.parse(reason) != null) return if (userRetry) null else reason
        // gkrost/universal-drive-core#1588: the item stays in someone else's drive whatever the clock says, so this refusal never expires either.
        if (reason == HydrationError.SHARED_ITEM_READ_ONLY_TOKEN) return if (userRetry) null else reason
        // Legacy non-parent_gone refusals have no deadline: make them eligible once after upgrade.
        val retryAt = detail.substringBefore('|').toLongOrNull() ?: return null
        return if (System.currentTimeMillis() < retryAt) reason else null
    }

    // The refusal a client's own retry (not the engine's `recovery-` replay) must not be answered from (gkrost/unidrive-cli#134).
    fun clearOfClientRetry(
        path: String,
        handleId: String,
    ) {
        if (!handleId.startsWith("recovery-")) runCatching { impl.stateDb.clearUploadRefusal(path) }
    }

    // The first pass's refusal step: a client's own retry (not the engine's `recovery-` replay) clears the refusal once it
    // holds the path's upload slot — an earlier in-flight upload may otherwise record its refusal after open_write cleared
    // it; recovery replays keep it (gkrost/unidrive-cli#134). Then the terminal answer for content on record as refused
    // (archive#493): the `failed` goes out with the stored token, the refusal stays the row it already has (#134,
    // finishRefused — not a new row), and the returned Completed ends the handle. Null when nothing is on record.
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
