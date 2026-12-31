package org.krost.unidrive.hydration

import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.util.UUID

/**
 * Progress of a released delete hold for `daemon.status`, from the `sweep_total` marks on the deletes: the count the
 * mount publishes only goes down, so a late client could not show "remaining of total" or tell two sweeps apart. Counts
 * only, no paths: the status is read by other programs.
 *
 * One marked unlink or rmdir is one item; one that fails stays owed. A sealed sweep counts by its `sweep_id`, never by
 * a mark's total: a refusal that gave its item back stays owed, an item spent without landing is counted off, and a
 * dropped sweep takes its bar with it. A sweep with no landing for [SWEEP_QUIET_MS] is cleared. Thread-safe.
 */
class DeleteSweepProgress(private val nowMs: () -> Long = System::currentTimeMillis) {
    /**
     * The `delete_sweep` object of `daemon.status`; it renders itself to spare the cli builders' function budget.
     */
    data class Snapshot(
        val sweepId: String,
        val total: Int,
        val remaining: Int,
        val startedAtMs: Long,
    ) {
        fun toJson(): JsonObject =
            buildJsonObject {
                put("sweep_id", sweepId)
                put("total", total)
                put("remaining", remaining)
                put("started_at_ms", startedAtMs)
            }
    }

    private class Sweep(
        val sweepId: String,
        // Declared by a bare mark: its completions match by total; a sealed sweep's by sweep_id.
        val declared: Boolean,
        val total: Int,
        var remaining: Int,
        val startedAtMs: Long,
        var lastActivityAtMs: Long,
    )

    private var active: Sweep? = null

    /**
     * A mark arrived: the first starts a sweep, the same total keeps it (the client re-declares after a restart), another
     * total is a new sweep. A mark never touches a sealed sweep's bar.
     */
    @Synchronized
    fun declared(total: Int) {
        if (total <= 0) return
        val now = nowMs()
        val current = live(now)
        if (current != null && current.declared && current.total == total) {
            current.lastActivityAtMs = now
            return
        }
        active = Sweep(UUID.randomUUID().toString(), declared = true, total, remaining = total, startedAtMs = now, lastActivityAtMs = now)
    }

    /**
     * A sealed sweep starts its bar with the BEGIN's `sweep_id` and count; also after a restart, over the items it can
     * still run, keeping the stored quiet stamp [lastActivityAtMs].
     */
    @Synchronized
    fun beginSealed(
        sweepId: String,
        total: Int,
        lastActivityAtMs: Long = nowMs(),
    ) {
        if (total <= 0) return
        active = Sweep(sweepId, declared = false, total, remaining = total, startedAtMs = nowMs(), lastActivityAtMs = lastActivityAtMs)
    }

    /**
     * A delete marked [total] without `sweep_id` answered ok. Another total belongs to an earlier hold and counts
     * nothing.
     */
    @Synchronized
    fun completed(total: Int) {
        val now = nowMs()
        val current = live(now)?.takeIf { it.declared && it.total == total } ?: return
        current.lastActivityAtMs = now
        current.remaining -= 1
        if (current.remaining <= 0) active = null
    }

    /**
     * One item of the sealed sweep [sweepId] counted off. `landed = false` (spent without landing) restarts no quiet
     * window.
     */
    @Synchronized
    fun completed(
        sweepId: String,
        landed: Boolean = true,
    ) {
        val now = nowMs()
        val current = live(now)?.takeIf { it.sweepId == sweepId } ?: return
        if (landed) current.lastActivityAtMs = now
        current.remaining -= 1
        if (current.remaining <= 0) active = null
    }

    /** The sweep was dropped; other bars stay. */
    @Synchronized
    fun dropped(sweepId: String) {
        if (active?.sweepId == sweepId) active = null
    }

    /**
     * Null when nothing was declared, all landed, or nothing arrived for [SWEEP_QUIET_MS].
     */
    @Synchronized
    fun snapshot(): Snapshot? {
        val current = live(nowMs()) ?: return null
        return Snapshot(current.sweepId, current.total, current.remaining, current.startedAtMs)
    }

    /** Forgets an expired sweep. */
    private fun live(now: Long): Sweep? {
        val current = active ?: return null
        if (now - current.lastActivityAtMs > SWEEP_QUIET_MS) {
            active = null
            return null
        }
        return current
    }

    companion object {
        /**
         * A large folder's recursive rmdir can occupy the engine for minutes before it completes, so the window is as
         * generous as [HydrationIpcHandler.OUTCOME_TTL_MS].
         */
        const val SWEEP_QUIET_MS: Long = 10 * 60_000L

        /**
         * A larger mark, or a number too wide for the parser, reads as unmarked rather than as a bar that never drains.
         */
        const val SWEEP_TOTAL_MAX: Int = 10_000_000
    }
}
