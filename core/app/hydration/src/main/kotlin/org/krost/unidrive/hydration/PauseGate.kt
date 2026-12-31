package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The daemon's pause: while set, no upload or download starts and the poll's enumeration waits; local writes still
 * queue. Held in memory only; a restarted daemon runs. It tracks the transfers in flight ([track]) for the rule applied
 * when a pause begins ([abortSlowTransfers]).
 */
class PauseGate(
    val clockMs: () -> Long = System::currentTimeMillis,
    private val nanoTime: () -> Long = System::nanoTime,
) {
    /**
     * `daemon.status`'s `paused`: [auto] a rule paused, not a person; [untilMs] when it resumes by itself, null = never.
     */
    data class State(
        val reason: String,
        val sinceMs: Long,
        val auto: Boolean,
        val untilMs: Long? = null,
    )

    /** What a [pause] call changed. */
    enum class Change {
        /** The daemon was running and is paused now. */
        STARTED,

        /** Reason, `auto` or end differ; the pause still began at the first request. */
        UPDATED,

        /** It was paused with exactly this state. */
        UNCHANGED,
    }

    private val state = MutableStateFlow<State?>(null)

    val current: State? get() = state.value

    val isPaused: Boolean get() = state.value != null

    /**
     * Pausing while paused keeps [State.sinceMs] and takes the new values (no [untilMs] makes it untimed). The resume
     * at [untilMs] is scheduled by [PauseRpcHandler][org.krost.unidrive.cli.PauseRpcHandler].
     */
    @Synchronized
    fun pause(
        reason: String,
        auto: Boolean,
        untilMs: Long? = null,
    ): Change {
        val previous = state.value
        val next = State(reason, previous?.sinceMs ?: clockMs(), auto, untilMs)
        state.value = next
        if (previous == null) pauseListeners.forEach { it() }
        return when {
            previous == null -> Change.STARTED
            previous == next -> Change.UNCHANGED
            else -> Change.UPDATED
        }
    }

    /** False when it was not paused. */
    @Synchronized
    fun resume(): Boolean {
        val wasPaused = state.value != null
        state.value = null
        if (wasPaused) resumeListeners.forEach { it() }
        return wasPaused
    }

    private val pauseListeners = CopyOnWriteArrayList<() -> Unit>()

    /** On each pause of a running daemon; must not block (runs inside [pause]). */
    fun onPause(listener: () -> Unit) {
        pauseListeners += listener
    }

    private val resumeListeners = CopyOnWriteArrayList<() -> Unit>()

    /** On each end of a pause; must not block (runs inside [resume]). */
    fun onResume(listener: () -> Unit) {
        resumeListeners += listener
    }

    /** Suspends while paused. */
    suspend fun awaitResumed() {
        state.first { it == null }
    }

    // ── transfers in flight ─────────────────────────────────────────────────────────────────────

    /**
     * One transfer in flight; its owner reports progress ([report] or [measuredBy]).
     */
    class Transfer internal constructor(
        val path: String,
        private val nanoTime: () -> Long,
    ) {
        @Volatile private var startedNanos = nanoTime()

        @Volatile private var done = 0L

        @Volatile private var total = 0L

        @Volatile private var probe: (() -> Long)? = null

        @Volatile internal var job: Job? = null

        @Volatile internal var abortedForPause = false

        /** A permit was granted: the rate is measured from here. */
        fun begin() {
            startedNanos = nanoTime()
        }

        /** The provider's progress. */
        fun report(
            done: Long,
            total: Long,
        ) {
            this.total = total
            this.done = done
        }

        /** Progress read from the staging file. */
        fun measuredBy(
            total: Long,
            bytesDone: () -> Long,
        ) {
            this.total = total
            this.probe = bytesDone
        }

        /** Bytes moved so far. */
        fun bytesDone(): Long = probe?.invoke() ?: done

        /** 0 when unknown. */
        val bytesTotal: Long get() = total

        /**
         * Null when nothing moved yet or the size is unknown.
         */
        fun etaMs(): Long? {
            val expected = total
            val moved = bytesDone()
            if (expected <= 0 || moved <= 0) return null
            if (moved >= expected) return 0
            val elapsedNs = nanoTime() - startedNanos
            if (elapsedNs <= 0) return null
            return ((expected - moved).toDouble() * elapsedNs / moved / NANOS_PER_MS).toLong()
        }
    }

    private val transfers: MutableSet<Transfer> = ConcurrentHashMap.newKeySet()

    /** Transfers in flight. */
    fun inFlightCount(): Int = transfers.size

    /**
     * Runs [block] as a transfer in flight. Throws [TransferPausedException] if paused or if a pause aborted it; other
     * failures and cancellations pass through.
     */
    suspend fun <T> track(
        path: String,
        block: suspend (Transfer) -> T,
    ): T {
        val transfer = Transfer(path, nanoTime)
        // Registered before the check, so a pause on either side of it sees the transfer.
        transfers += transfer
        try {
            if (isPaused) throw TransferPausedException()
            return coroutineScope { runAbortable(transfer, block) }
        } finally {
            transfers -= transfer
        }
    }

    private suspend fun <T> CoroutineScope.runAbortable(
        transfer: Transfer,
        block: suspend (Transfer) -> T,
    ): T {
        // Undispatched: no extra hop before the transfer (test dispatchers count on it).
        val work = async(start = CoroutineStart.UNDISPATCHED) { block(transfer) }
        transfer.job = work
        if (transfer.abortedForPause) work.cancel(PauseCancellation())
        try {
            return work.await()
        } catch (e: CancellationException) {
            if (transfer.abortedForPause && currentCoroutineContext().isActive) throw TransferPausedException()
            throw e
        }
    }

    /**
     * A pause has begun: transfers with less than [finishUnderMs] left finish, others (no estimate included) are
     * aborted. Returns how many.
     */
    fun abortSlowTransfers(finishUnderMs: Long = FINISH_UNDER_MS): Int {
        var aborted = 0
        for (transfer in transfers) {
            val eta = transfer.etaMs()
            if (eta != null && eta < finishUnderMs) continue
            transfer.abortedForPause = true
            transfer.job?.cancel(PauseCancellation())
            aborted++
        }
        return aborted
    }

    private class PauseCancellation : CancellationException("paused")

    companion object {
        /** A transfer that needs less than this much longer is left to finish when a pause begins. */
        const val FINISH_UNDER_MS: Long = 10_000

        /**
         * The reason of the account-level hold on a full remote drive; a free word, the client words it.
         */
        const val QUOTA_HOLD_REASON = "quota"

        private const val NANOS_PER_MS = 1_000_000.0
    }
}

/**
 * A transfer stopped or refused by the pause, not a failure: an upload stays queued, a download answers `paused`. No
 * stack trace: control flow.
 */
class TransferPausedException : RuntimeException("paused", null, false, false)
