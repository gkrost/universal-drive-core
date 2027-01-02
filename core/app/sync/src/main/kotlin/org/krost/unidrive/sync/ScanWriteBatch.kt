package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry

/**
 * Groups local-scan DB writes into short transactions so other processes are not blocked for the whole walk.
 * Commits at [maxWrites] or [intervalMs], pauses [yieldMs] before reopening (probabilistic fairness for
 * SQLite's polling busy handler). Not thread-safe; leaves transaction management to callers that own an open batch.
 */
class ScanWriteBatch(
    private val db: StateDatabase,
    private val intervalMs: Long = SyncEngine.PASS1_COMMIT_INTERVAL_MS,
    private val maxWrites: Int = SyncEngine.PASS1_COMMIT_MAX_ACTIONS,
    private val yieldMs: Long = YIELD_MS,
    private val nowMs: () -> Long = { System.nanoTime() / 1_000_000 },
    private val sleeper: (Long) -> Unit = { Thread.sleep(it) },
) {
    private val callerOwnsBatch = db.ownsOpenBatch()
    private var open = false
    private var openedAt = 0L
    private var writes = 0
    private var pauseSince = NO_PAUSE

    /** Writes `build(current)` if [path]'s row still matches [snapshot]; returns false if another writer changed it. */
    fun upsertIfCurrent(
        path: String,
        snapshot: SyncEntry?,
        build: (SyncEntry?) -> SyncEntry,
    ): Boolean {
        if (!callerOwnsBatch) {
            val opening = !open
            if (opening) settlePause()
            // Call beginBatch every time: another thread may have committed the open batch, and the re-read needs the lock.
            db.beginBatch()
            if (opening) {
                open = true
                openedAt = nowMs()
                writes = 0
            }
        }
        val current = db.getEntry(path)
        if (!sameRow(current, snapshot)) return false
        // Preserve marks on refresh; clear them on a new row.
        db.upsertEntry(build(current), keepMarks = snapshot != null)
        writes++
        if (open && (writes >= maxWrites || expired())) commitAndPause()
        return true
    }

    /** Commits the open transaction once it is [intervalMs] old. */
    fun releaseIfExpired() {
        if (open && expired()) commitAndPause()
    }

    /** Commits the open transaction, if any, freeing the write lock. */
    fun release() {
        if (!open) return
        db.commitBatch()
        open = false
    }

    /** Rolls back only the currently open transaction; earlier commits stay. */
    fun rollback() {
        if (!open) return
        open = false
        db.rollbackBatch()
    }

    private fun commitAndPause() {
        release()
        pauseSince = nowMs()
    }

    private fun settlePause() {
        if (pauseSince == NO_PAUSE) return
        val left = yieldMs - (nowMs() - pauseSince)
        pauseSince = NO_PAUSE
        if (left > 0) sleeper(left)
    }

    private fun expired() = nowMs() - openedAt >= intervalMs

    // Compare only columns the scan decides on; unrelated stamps may drift safely.
    private fun sameRow(
        a: SyncEntry?,
        b: SyncEntry?,
    ): Boolean =
        if (a == null || b == null) {
            a == b
        } else {
            a.remoteId == b.remoteId && a.remoteHash == b.remoteHash && a.localHash == b.localHash &&
                a.localMtime == b.localMtime && a.localSize == b.localSize && a.isHydrated == b.isHydrated &&
                a.isFolder == b.isFolder && a.remoteSize == b.remoteSize
        }

    companion object {
        // ~2x SQLite's 100 ms busy-handler polling interval so another process can grab the lock.
        const val YIELD_MS: Long = 200L

        private const val NO_PAUSE = -1L
    }
}
