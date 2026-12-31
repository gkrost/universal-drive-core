package org.krost.unidrive.hydration

import org.krost.unidrive.hydration.HydrationImpl.BlockedUploads
import org.krost.unidrive.hydration.HydrationImpl.UploadHealth
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.fileTotals

/**
 * One read of the rows and slots; [oldestSinceMs] is what [UploadHealth.oldestPendingAgeMs] is measured from.
 */
@Suppress("LongParameterList") // one value per count of the status reply; a record for them would only move the list
internal class UploadSnapshot(
    val pending: Int,
    val inFlight: Int,
    val failed: Int,
    val oldestSinceMs: Long?,
    val takenAtMs: Long,
    val blocked: BlockedUploads,
    val retrying: Int,
    val nextTryAtMs: Long?,
    val deferred: Int,
    val conflicts: Int,
    val cloudOnly: Int = 0,
    val parentGone: ParentGoneUploads = ParentGoneUploads(),
) {
    /** The same reading, confirmed still current at [atMs]: the stamp a front-end tells fresh from frozen by. */
    fun confirmedAt(atMs: Long) = UploadSnapshot(pending, inFlight, failed, oldestSinceMs, atMs, blocked, retrying, nextTryAtMs, deferred, conflicts, cloudOnly, parentGone)

    fun health(nowMs: Long) =
        UploadHealth(
            pending, inFlight, failed, oldestSinceMs?.let { (nowMs - it).coerceAtLeast(0) }, blocked, takenAtMs,
            retrying, nextTryAtMs, deferred = deferred, conflicts = conflicts, cloudOnly = cloudOnly, parentGone = parentGone,
        )
}

/** Alive file rows without local bytes, one aggregate query with the upload snapshot. */
internal fun StateDatabase.cloudOnlyFiles(): Int = fileTotals().notHydrated
