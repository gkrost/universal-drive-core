package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.hydration.HydrationEvent
import org.krost.unidrive.hydration.PauseGate
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.ipc.PauseReply
import org.krost.unidrive.ipc.PausedState

/**
 * RPC handlers for `daemon.pause` and `daemon.resume` (docs/dev/specs/unidrive-daemon-design.md §4.7).
 * State is in-memory only; the timer polls the wall clock every [CLOCK_RECHECK_MS] so sleep/clock jumps wake promptly.
 */
class PauseRpcHandler(
    private val gate: PauseGate,
    private val scope: CoroutineScope,
    private val publish: (HydrationEvent) -> Unit,
) {
    // Guarded by synchronized(gate).
    private var timer: Job? = null

    // Guarded by synchronized(gate). While true, nothing may unpause the daemon until vault.unlock.
    private var vaultLocked = false

    fun pause(jsonRequest: String): String {
        val body = jsonRequest.asJsonObjectOrNull()
        val reasonElement = body?.get("reason") ?: return MISSING_REASON
        val reason = (reasonElement as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (reason == null || !REASON.matches(reason)) return INVALID_REASON
        // Clients must not claim programmatic reasons, or unlock/quota release would end their pause.
        if (reason == VAULT_LOCKED_REASON || reason == PauseGate.QUOTA_HOLD_REASON) return INVALID_REASON
        val auto =
            when (val element = body["auto"]) {
                null -> false
                else -> element.strictBooleanOrNull() ?: return INVALID_AUTO
            }
        val untilMs =
            when (val element = body["until_ms"]) {
                null -> null
                else -> element.strictLongOrNull() ?: return INVALID_UNTIL
            }
        if (untilMs != null && untilMs <= gate.clockMs()) return UNTIL_IN_PAST
        // Keep state, abort and event atomic so concurrent requests cannot reorder events.
        synchronized(gate) {
            val change = gate.pause(reason, auto, untilMs)
            val state = checkNotNull(gate.current) { "paused just now" }
            if (change == PauseGate.Change.STARTED) gate.abortSlowTransfers()
            if (change != PauseGate.Change.UNCHANGED) {
                armTimer(untilMs)
                publish(HydrationEvent.Paused(state.reason, state.sinceMs, state.auto, state.untilMs))
            }
            return PauseReply(paused = PausedState(state.reason, state.sinceMs, state.auto, state.untilMs)).encode()
        }
    }

    fun resume(): String {
        synchronized(gate) {
            if (vaultLocked) return VAULT_LOCKED
            cancelTimer()
            if (gate.resume()) publish(HydrationEvent.Resumed())
        }
        return OkReply().encode()
    }

    private fun cancelTimer() {
        timer?.cancel()
        timer = null
    }

    /** Programmatic pause for `vault.lock`; preserves manual (`auto=false`) and timed pauses. */
    fun pauseForVaultLock() {
        synchronized(gate) {
            vaultLocked = true
            val current = gate.current
            if (current != null && (!current.auto || current.untilMs != null)) return
            val change = gate.pause(VAULT_LOCKED_REASON, auto = true, untilMs = null)
            if (change == PauseGate.Change.UNCHANGED) return
            gate.abortSlowTransfers()
            val state = checkNotNull(gate.current) { "paused just now" }
            publish(HydrationEvent.Paused(state.reason, state.sinceMs, state.auto, state.untilMs))
        }
    }

    /** Ends only a [VAULT_LOCKED_REASON] pause; returns true if one ended. */
    fun resumeForVaultUnlock(): Boolean =
        synchronized(gate) {
            vaultLocked = false
            if (gate.current?.reason != VAULT_LOCKED_REASON) return@synchronized false
            gate.resume().also { if (it) publish(HydrationEvent.Resumed()) }
        }

    /** Programmatic pause for a full remote drive; does not displace manual pauses or vault lock. */
    fun pauseForQuota(): Boolean =
        synchronized(gate) {
            val current = gate.current
            when {
                current?.reason == PauseGate.QUOTA_HOLD_REASON -> return@synchronized true
                vaultLocked || current != null && (!current.auto || current.reason == VAULT_LOCKED_REASON) -> return@synchronized false
            }
            val change = gate.pause(PauseGate.QUOTA_HOLD_REASON, auto = true, untilMs = null)
            if (change == PauseGate.Change.UNCHANGED) return@synchronized true
            cancelTimer()
            gate.abortSlowTransfers()
            val state = checkNotNull(gate.current) { "paused just now" }
            publish(HydrationEvent.Paused(state.reason, state.sinceMs, state.auto, state.untilMs))
            true
        }

    /** Ends only a quota hold pause; returns true if one ended. */
    fun resumeForQuotaRelease(): Boolean =
        synchronized(gate) {
            if (gate.current?.reason != PauseGate.QUOTA_HOLD_REASON) return@synchronized false
            gate.resume().also { if (it) publish(HydrationEvent.Resumed()) }
        }

    private fun armTimer(untilMs: Long?) {
        cancelTimer()
        if (untilMs == null) return
        timer =
            scope.launch {
                val self = coroutineContext.job
                while (true) {
                    val remaining = untilMs - gate.clockMs()
                    if (remaining <= 0) break
                    delay(minOf(remaining, CLOCK_RECHECK_MS))
                }
                synchronized(gate) {
                    // Ignore if a newer pause or resume already replaced this timer.
                    if (timer !== self) return@launch
                    timer = null
                    if (vaultLocked) {
                        gate.pause(VAULT_LOCKED_REASON, auto = true, untilMs = null)
                        val state = checkNotNull(gate.current) { "paused just now" }
                        publish(HydrationEvent.Paused(state.reason, state.sinceMs, state.auto, state.untilMs))
                    } else if (gate.resume()) {
                        publish(HydrationEvent.Resumed(HydrationEvent.Resumed.TIMEOUT))
                    }
                }
            }
    }

    companion object {
        const val REASON_MAX_LENGTH = 32
        const val VAULT_LOCKED_REASON = "vault_locked"
        const val CLOCK_RECHECK_MS = 30_000L

        private val REASON = Regex("[a-z0-9_]{1,$REASON_MAX_LENGTH}")

        private val MISSING_REASON = refusal("missing_reason")
        private val INVALID_REASON = refusal("invalid_reason")
        private val INVALID_AUTO = refusal("invalid_auto")
        private val INVALID_UNTIL = refusal("invalid_until")
        private val UNTIL_IN_PAST = refusal("until_in_past")
        private val VAULT_LOCKED = refusal(IpcErrorTokens.VaultLocked.token)

        private fun refusal(error: String): String = ErrorReply(error = error).encode()
    }
}
