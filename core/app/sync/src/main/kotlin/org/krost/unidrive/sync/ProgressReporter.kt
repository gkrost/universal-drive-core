package org.krost.unidrive.sync

import org.krost.unidrive.engine.RemoteShrinkTripped

interface ProgressReporter {
    fun onScanProgress(
        phase: String,
        count: Int,
    )

    /** Wall-clock seconds the matching phase took on the previous run, if known. */
    fun onScanHistoricalHint(
        phase: String,
        lastSecs: Long,
    ) {}

    /** Final item count of the matching phase on the previous run, for fraction-based ETA. */
    fun onScanCountHint(
        phase: String,
        lastCount: Int,
    ) {}

    /** Raw ISO-8601 `delta_cursor` for this scan (null on first sync / reset) and whether the prior gather completed cleanly. */
    fun onScanCursorHint(
        phase: String,
        cursor: String?,
        complete: Boolean = true,
    ) {}

    /** Reconcile heartbeat: [processed] of [total] (remote ∪ local) paths walked. */
    fun onReconcileProgress(
        processed: Int,
        total: Int,
    ) {}

    /** Post-reconcile action count: [total] executed vs [preFilterTotal] planned before [filterReason]. */
    fun onActionCount(
        total: Int,
        preFilterTotal: Int = total,
        filterReason: String? = null,
    )

    /** A scoped run left [count] top-level local entries outside the scope unscanned. Never called with 0. */
    fun onScopeSkipped(count: Int) {}

    fun onActionProgress(
        index: Int,
        total: Int,
        action: String,
        path: String,
    )

    fun onTransferProgress(
        path: String,
        bytesTransferred: Long,
        totalBytes: Long,
    )

    fun onSyncComplete(
        downloaded: Int,
        uploaded: Int,
        conflicts: Int,
        durationMs: Long,
        actionCounts: Map<String, Int> = emptyMap(),
        failed: Int = 0,
    )

    fun onWarning(message: String)

    /**
     * Deletion safeguard tripped in a dry run or daemon mode ([deferred]: planned deletes dropped for this cycle).
     * Delegating or fan-out reporters must forward this so the typed outcome is not swallowed.
     */
    fun onSafeguard(
        trip: SafeguardTripped,
        deferred: Boolean,
    ) = onWarning(SafeguardText.warning(trip, deferred))

    /** Remote-shrink guard tripped (dry run only; other modes throw). Delegating reporters must forward. */
    fun onSafeguard(trip: RemoteShrinkTripped) = onWarning(trip.message)

    /** Empty-`sync_root` guard tripped (dry run only; other modes throw). */
    fun onSafeguard(trip: EmptySyncRootTripped) = onWarning(trip.message)

    /** `sync_root`-changed guard tripped; aborts with [SyncRootChangedTrippedException] after this call in every mode. */
    fun onSafeguard(trip: SyncRootChangedTripped) = onWarning(trip.message)

    /** Scope guard tripped (dry run only; other modes throw). */
    fun onSafeguard(trip: ScopeGuardTripped) = onWarning(trip.message)

    object Silent : ProgressReporter {
        override fun onScanProgress(
            phase: String,
            count: Int,
        ) {}

        override fun onActionCount(
            total: Int,
            preFilterTotal: Int,
            filterReason: String?,
        ) {}

        override fun onActionProgress(
            index: Int,
            total: Int,
            action: String,
            path: String,
        ) {}

        override fun onTransferProgress(
            path: String,
            bytesTransferred: Long,
            totalBytes: Long,
        ) {}

        override fun onSyncComplete(
            downloaded: Int,
            uploaded: Int,
            conflicts: Int,
            durationMs: Long,
            actionCounts: Map<String, Int>,
            failed: Int,
        ) {}

        override fun onWarning(message: String) {}
    }
}
