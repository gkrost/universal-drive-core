package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.PendingUploads
import org.krost.unidrive.sync.StateChangeStamp
import org.slf4j.Logger
import java.util.concurrent.atomic.AtomicReference

/**
 * The inputs of [UploadSnapshot] short of the slow part. [db] is state.db's change stamp (null during a manual batch:
 * never "unchanged"), [cloud] what the cloud-only count follows, [slots] a digest of the upload slots. Equal inputs mean
 * an equal snapshot, but for the cache files [UploadSnapshotCache.maxAgeMs] covers.
 */
internal data class UploadInputs(
    val db: StateChangeStamp?,
    val rules: Long,
    val scope: Int,
    val cloud: Pair<Long, Long?>,
    val slots: Long,
    val inFlight: Int,
    val conflicts: Int,
) {
    fun sameAs(other: UploadInputs): Boolean = db != null && this == other
}

/**
 * The upload queue as `daemon.status` serves it. A reading is O(pending rows), so it is taken only when its
 * [UploadInputs] changed; an unchanged one is served with its stamp moved to now, which is how a front-end tells it from
 * a frozen one. The cloud-only count is carried over until an enumeration or an eviction or dehydrate. Whether a pending
 * row's file is still cached has no change to watch, so [maxAgeMs] bounds it, as long as a "present" answer is kept
 * ([PendingUploads.DEFAULT_VERDICT_TTL_MS]). Null until the first reading: unknown, not "nothing pending".
 */
internal class UploadSnapshotCache(
    private val scope: CoroutineScope,
    private val log: Logger,
    private val inputs: () -> UploadInputs,
    private val take: (reuseCloudOnly: Int?) -> UploadSnapshot,
    private val clock: () -> Long = System::currentTimeMillis,
    private val maxAgeMs: Long = PendingUploads.DEFAULT_VERDICT_TTL_MS,
) {
    private class Reading(
        val snapshot: UploadSnapshot,
        val inputs: UploadInputs,
        val takenAtMs: Long,
        val cloudAtMs: Long,
    )

    private val reading = AtomicReference<Reading?>(null)
    private val refresh = AtomicReference<Job?>(null)

    // Limits the unavailable WARN per cause.
    @Volatile private var lastWarnCause: String? = null

    @Volatile private var lastWarnAtMs: Long = 0

    suspend fun current(waitMs: Long): UploadSnapshot? {
        // With a previous reading there is little to wait for.
        val wait = if (reading.get() == null) waitMs else minOf(waitMs, REFRESH_WAIT_MS)
        withTimeoutOrNull(wait) { refreshJob().join() }
        return reading.get()?.snapshot
    }

    // Single flight, on the IO dispatcher.
    private fun refreshJob(): Job {
        while (true) {
            val running = refresh.get()
            if (running != null && running.isActive) return running
            val job = scope.launch(start = CoroutineStart.LAZY) { refreshIfChanged() }
            if (refresh.compareAndSet(running, job)) {
                job.start()
                return job
            }
            job.cancel()
        }
    }

    // Any failure keeps the previous reading.
    @Suppress("TooGenericExceptionCaught")
    private suspend fun refreshIfChanged() {
        try {
            withContext(Dispatchers.IO) {
                val now = clock()
                val current = inputs()
                val last = reading.get()
                if (last != null && current.sameAs(last.inputs) && now - last.takenAtMs < maxAgeMs) {
                    reading.set(Reading(last.snapshot.confirmedAt(now), last.inputs, last.takenAtMs, last.cloudAtMs))
                } else {
                    val keepCloud = last != null && current.cloud == last.inputs.cloud && now - last.cloudAtMs < maxAgeMs
                    reading.set(Reading(take(if (keepCloud) last.snapshot.cloudOnly else null), current, now, if (keepCloud) last.cloudAtMs else now))
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // A permanently busy state.db must not flood the log.
            val message = e.message
            val now = clock()
            if (message != lastWarnCause || now - lastWarnAtMs >= WARN_INTERVAL_MS) {
                LogPath.warn(log, "upload health unavailable: {}: {}", e.nameAndStatus(), LogPath.atDebug(message))
                lastWarnCause = message
                lastWarnAtMs = now
            }
        }
    }

    companion object {
        /** Wait for a re-reading when a previous one can be served. */
        const val REFRESH_WAIT_MS: Long = 100

        /** Per cause. */
        const val WARN_INTERVAL_MS: Long = 60_000
    }
}
