package org.krost.unidrive.hydration

import org.krost.unidrive.telemetry.RetryOutcomeRecord
import org.krost.unidrive.telemetry.RetryOutcomeWrite
import org.krost.unidrive.telemetry.TransferDirection
import org.krost.unidrive.telemetry.TransferHandle
import org.krost.unidrive.telemetry.TransferHistory
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap

/**
 * The round timers and the `history.retry` admission of one [HydrationImpl].
 *
 * - [scheduleRound]: one timer per path, and a retry takes its place, so a path never uploads twice.
 * - [retryUpload]: runs a round's admission checks now. A conflict and a moved cloud version are refused (the user
 *   resolves a conflict). The outcome is stored under the request id before the submission is queued, so a resend
 *   cannot start a second transfer. Acceptance means queued; execution checks again.
 */
internal class HistoryRetryRounds(
    private val impl: HydrationImpl,
) {
    // Scheduled rounds by path.
    private val pendingRounds = ConcurrentHashMap<String, Job>()

    // Dispatched submissions with no slot yet, so a second retry cannot pass in the gap.
    private val retrySubmissions = ConcurrentHashMap<String, Unit>()

    // One admission at a time.
    private val retryAdmissionLock = Any()

    /** [waitMs] from now; leaves the map either way. */
    fun scheduleRound(
        failedPath: String,
        waitMs: Long,
        round: Int,
    ) {
        val timer =
            impl.recoveryUploadScope.launch {
                try {
                    kotlinx.coroutines.delay(waitMs)
                    val entry = impl.stateDb.getEntry(failedPath) ?: return@launch // deleted or renamed away
                    if (!waitingForUpload(entry) || impl.isUploading(failedPath) || !impl.replayable(failedPath)) return@launch
                    val cachePath = impl.mount.resolveCachePath(failedPath)
                    if (impl.refusedEarlier(failedPath, cachePath) != null) return@launch
                    val handleId = "engine-retry-$round"
                    if (entry.remoteId == null) {
                        impl.launchSerializedUpload(failedPath, cachePath, handleId, baseEtag = null)
                    } else {
                        impl.launchDirtyReplay(entry, cachePath, handleId)
                    }
                } finally {
                    pendingRounds.remove(failedPath)
                }
            }
        pendingRounds[failedPath] = timer
    }

    fun retryUpload(
        path: String,
        payloadOperationId: String,
        requestId: String,
    ): HistoryRetryOutcome {
        val h = impl.history ?: return HistoryRetryOutcome.Refused("retry_unavailable")
        // The checks read live state the submission must follow without a gap.
        synchronized(retryAdmissionLock) {
            val cachePath = impl.mount.resolveCachePath(path)
            val refusal = admit(path, cachePath)
            if (refusal != null) {
                return recordRefusal(h, requestId, payloadOperationId, refusal)
            }
            val entry = impl.stateDb.getEntry(path)
            if (entry == null || !waitingForUpload(entry)) {
                // The row stopped waiting meanwhile.
                return recordRefusal(h, requestId, payloadOperationId, "not_retryable")
            }
            val tx =
                h.begin(
                    TransferDirection.UPLOAD,
                    path,
                    bytesTotal = runCatching { Files.size(cachePath) }.getOrNull(),
                    maxAttempts = impl.maxUploadAttempts,
                )
            when (val recorded = h.recordRetryOutcome(requestId, RetryOutcomeRecord(payloadOperationId, true, tx.operationId, null, System.currentTimeMillis()))) {
                is RetryOutcomeWrite.Existing ->
                    // Another answer for this request id is on file: replay it.
                    return outcomeFor(RetryOutcomeRecord.decode(recorded.value), payloadOperationId)
                RetryOutcomeWrite.NotRecorded -> return HistoryRetryOutcome.Refused("queue_unavailable")
                RetryOutcomeWrite.Recorded -> Unit
            }
            // The retry takes the pending round's place.
            pendingRounds.remove(path)?.cancel()
            impl.exhaustedRounds.remove(path)
            retrySubmissions[path] = Unit
            val handleId = "history-retry-$requestId"
            impl.recoveryUploadScope.launch {
                try {
                    if (entry.remoteId == null) {
                        impl.launchSerializedUpload(path, cachePath, handleId, baseEtag = null, presetTx = tx)
                    } else {
                        impl.launchDirtyReplay(entry, cachePath, handleId, presetTx = tx)
                    }
                } finally {
                    retrySubmissions.remove(path)
                }
            }
            return HistoryRetryOutcome.Admitted(tx.operationId)
        }
    }

    /**
     * Null when all checks hold, else the refusal token. A conflict shows as a row no longer waiting or superseded, so it
     * needs no check of its own; the provider's precondition is the final guard.
     */
    private fun admit(
        path: String,
        cachePath: java.nio.file.Path,
    ): String? {
        val entry = impl.stateDb.getEntry(path) ?: return "not_retryable"
        if (!waitingForUpload(entry)) return "not_retryable"
        if (impl.isUploading(path) || retrySubmissions.containsKey(path) || !impl.uploadQueueHasRoom()) {
            return "busy"
        }
        if (!Files.exists(cachePath)) return "source_changed"
        // While a full drive's hold stands, re-queueing a remote_space row would meet the same refusal.
        if (impl.quotaHoldActive && impl.holdsRemoteSpaceDeferral(path)) return "quota_hold"
        if (impl.refusedEarlier(path, cachePath, userRetry = true) != null) return "refused_bytes"
        // The replay's base check: a moved cloud version sends nothing, both copies survive.
        if (entry.remoteId != null) {
            val base = entry.editBase
            if (!base.isNullOrEmpty() && entry.writeToken != null && !entry.isBasedOn(base)) return "destination_changed"
        }
        return null
    }

    // A never-uploaded row waits while hydrated, an uploaded one while its copy is an unsent edit.
    private fun waitingForUpload(entry: org.krost.unidrive.sync.model.SyncEntry): Boolean =
        if (entry.remoteId == null) entry.isHydrated else impl.isDirtyReplayCandidate(entry)

    // Returns the refusal, or the answer already on file for this request id.
    private fun recordRefusal(
        h: TransferHistory,
        requestId: String,
        payloadOperationId: String,
        token: String,
    ): HistoryRetryOutcome =
        when (val recorded = h.recordRetryOutcome(requestId, RetryOutcomeRecord(payloadOperationId, false, null, token, System.currentTimeMillis()))) {
            is RetryOutcomeWrite.Existing -> outcomeFor(RetryOutcomeRecord.decode(recorded.value), payloadOperationId)
            else -> HistoryRetryOutcome.Refused(token)
        }

    // A record for another payload is a reused request id.
    private fun outcomeFor(
        record: RetryOutcomeRecord?,
        payloadOperationId: String,
    ): HistoryRetryOutcome {
        if (record == null) return HistoryRetryOutcome.Refused("queue_unavailable")
        if (record.payloadOperationId != payloadOperationId) return HistoryRetryOutcome.Refused("idempotency_conflict")
        return if (record.accepted) HistoryRetryOutcome.Admitted(checkNotNull(record.newOperationId)) else HistoryRetryOutcome.Refused(record.errorToken ?: "not_retryable")
    }
}
