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
 * Everything [UploadSnapshot] is computed from, short of the slow part. [db] is state.db's change stamp (null while a manual
 * batch is open: never "unchanged"), [rules] the ignore rules' generation, [scope] the standing scope, [cloud] what the cloud-only count follows (see below), [slots] a digest of the
 * upload slots (path, when queued, retry time), [inFlight] and [conflicts] the two live counters. Equal inputs mean an
 * equal snapshot, except for the files in the cache that [UploadSnapshotCache.maxAgeMs] covers.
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
 * The upload queue as `daemon.status` serves it (gkrost/unidrive-cli#1080). The reading is O(pending rows), so it is taken when
 * an [UploadInputs] it depends on has changed, not per poll: a poll checks the inputs (a lookup of a few numbers, on the IO
 * dispatcher, because state.db's monitor may be held by a save) and takes the reading again only when they differ. A poll that
 * finds them equal serves the same reading with its stamp moved to now: the reading was verified current, and the stamp is how a
 * front-end tells that from a frozen one (archive#747).
 *
 * The cloud-only count (a COUNT over every alive row, not only the pending ones) is carried over from the previous reading until
 * an enumeration has finished or the cache was evicted or dehydrated ([UploadInputs.cloud]): the issue's own rule, "after an enumeration or an
 * eviction only". A download that hydrates a file shows after [maxAgeMs] at the latest.
 *
 * One input has no change to watch: whether a pending row's file is still in the cache (the engine drops a row whose file is gone).
 * [maxAgeMs] bounds it, the same 30 s the answer "present" is remembered for ([PendingUploads.DEFAULT_VERDICT_TTL_MS]).
 *
 * A status request waits for the very first reading up to the time it is given and for a later one only briefly
 * ([REFRESH_WAIT_MS]), serving the previous reading meanwhile. Null while there has never been a reading: unknown, not "nothing pending".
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

    // archive#747: the last "upload health unavailable" WARN and its cause, so the warning repeats at most once per minute per cause.
    @Volatile private var lastWarnCause: String? = null

    @Volatile private var lastWarnAtMs: Long = 0

    suspend fun current(waitMs: Long): UploadSnapshot? {
        // With a previous reading to serve there is little to wait for; without one, wait the full time.
        val wait = if (reading.get() == null) waitMs else minOf(waitMs, REFRESH_WAIT_MS)
        withTimeoutOrNull(wait) { refreshJob().join() }
        return reading.get()?.snapshot
    }

    // Single flight: the running refresh, or a new one on the IO dispatcher.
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

    // Whatever the reading throws (a busy or damaged state.db, a vanished cache) leaves the previous reading in place.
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
            // archive#747: a permanently busy state.db used to repeat this WARN on every status request;
            // once per minute per cause is enough to keep it in the log without flooding it.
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
        /** archive#658: how long a status request waits for a re-reading when it has a previous reading to serve. */
        const val REFRESH_WAIT_MS: Long = 100

        /** archive#747: the "upload health unavailable" WARN repeats at most this often (per cause). */
        const val WARN_INTERVAL_MS: Long = 60_000
    }
}
