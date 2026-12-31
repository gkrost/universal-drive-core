package org.krost.unidrive.hydration

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.ACCESS_TIME_PRECISION_MS
import org.krost.unidrive.sync.HydrationStatsSummary
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.hydrationStatsSummary
import org.krost.unidrive.sync.noteHydrationAccesses
import org.krost.unidrive.sync.recordHydrationPlacement
import org.slf4j.LoggerFactory

private val log = LoggerFactory.getLogger("org.krost.unidrive.hydration.HydrationStats")

/**
 * The write half of `hydration_stats` (columns: [org.krost.unidrive.sync.recordHydrationPlacement]). Placements are
 * written at once. Access times are kept in memory and written once per [flushIntervalMs], or reads would amplify into
 * writes; a stop (the scope is joined before state.db closes) loses at most one window. The `daemon.status` aggregate is
 * refreshed after each flush, never read on the status path.
 */
class HydrationStats(
    private val db: StateDatabase,
    private val scope: CoroutineScope,
    private val flushIntervalMs: Long,
) {
    /** Path to newest access (epoch ms) since the last flush. */
    private val pending = ConcurrentHashMap<String, Long>()

    private val loopStarted = AtomicBoolean(false)

    /** Last summary read, null before the first. */
    @Volatile
    internal var summary: HydrationStatsSummary? = null
        private set

    /** Access batches written (tests). */
    @Volatile
    internal var accessBatches = 0
        private set

    /** A placement's kind is the table's `last_type`. */
    companion object {
        // The kinds live with the table's semantics (org.krost.unidrive.sync); these keep the mount's names.
        internal const val PLACED_BY_READ = org.krost.unidrive.sync.PLACED_BY_READ // a cold open_read's download
        internal const val PLACED_BY_HYDRATE = org.krost.unidrive.sync.PLACED_BY_HYDRATE // the hydrate verb's download

        /** The precision the access time is kept at. */
        const val DEFAULT_FLUSH_MS = ACCESS_TIME_PRECISION_MS
    }

    /** Remembers the access; no database work, as this runs on every read. */
    fun access(path: String) {
        pending.merge(path, System.currentTimeMillis()) { kept, arrived -> maxOf(kept, arrived) }
        startSweep()
    }

    /** A download placed content at [path]. A telemetry failure never fails the read. */
    @Suppress("TooGenericExceptionCaught") // whatever the write fails on, the read it rode in on must not fail with it
    fun placement(
        path: String,
        type: String,
    ) {
        try {
            db.recordHydrationPlacement(path, type)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("recording the placement of {} failed ({}); the next placement reports the row", LogPath.of(path), e.javaClass.simpleName)
            log.debug("recording the placement of {} failed ({}); the next placement reports the row", path, e.toString())
        }
    }

    /** One database write of the pending accesses; failures are retried by the next flush. */
    @Suppress("TooGenericExceptionCaught") // whatever the flush fails on, the next window tries again
    fun flush() {
        val drained = LinkedHashMap<String, Long>()
        for ((path, at) in pending) {
            if (pending.remove(path, at)) drained[path] = at
        }
        if (drained.isNotEmpty()) {
            try {
                db.noteHydrationAccesses(drained)
                accessBatches += 1
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("flushing {} access time(s) failed; they are tried again next flush", drained.size, e)
                // Put back, not dropped.
                drained.forEach { (path, at) -> pending.merge(path, at) { kept, arrived -> maxOf(kept, arrived) } }
            }
        }
        summary = runCatching { db.hydrationStatsSummary() }.getOrNull()
    }

    private fun startSweep() {
        if (flushIntervalMs <= 0) return // tests drive [flush] themselves
        if (!loopStarted.compareAndSet(false, true)) return
        scope.launch {
            while (isActive) {
                delay(flushIntervalMs)
                flush()
            }
        }
    }
}
