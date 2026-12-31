package org.krost.unidrive.cli

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.ipc.EnumerateDoneEvent
import org.krost.unidrive.ipc.EnumerateStartedReply
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.EnumerateResult
import org.slf4j.LoggerFactory
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

/**
 * IPC verb handler for `sync.enumerate` (docs/dev/specs/mount-view-refresh-design.md §4.1):
 * a one-way remote→state.db refresh for view consumers (the FUSE mount). Mirrors
 * [RefreshRpcHandler]'s in-flight + post-reply-terminal-event shape.
 *
 * Synchronous reply: `{"ok":true,"job_id":"<uuid>"}` immediately, or a refusal that starts nothing, in this
 * order: `invalid_reset` for a top-level `reset` that is not a JSON boolean, `paused` while the daemon is paused,
 * `{"ok":false,"error":"busy",...}` if another enumeration is in flight.
 *
 * Terminal event (`enumerate.done`) is emitted post-reply via [emit] (the daemon
 * wires `IpcServer::emit`). At most one enumeration per daemon at a time —
 * serialised via [inFlight] with a compareAndSet-before-launch guard so a second
 * concurrent request can never slip through the gap between launch and registration.
 *
 * [engine] is the daemon's MountEngine (archive#560 U3); either front-end runs the same enumeration.
 */
/**
 * Runs the enumeration on [kotlinx.coroutines.Dispatchers.IO]. Its reap, settle and cursor work is blocking JDBC and file
 * stats with no suspension point, so on the caller's dispatcher it would hold that thread for the whole pass.
 */
internal class OffLoopEnumeration(
    private val delegate: EnumerationEntryPoint,
) : EnumerationEntryPoint {
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult =
        kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) { delegate.enumerateRemoteIntoState(reset) }
}

class EnumerateRpcHandler(
    private val engine: EnumerationEntryPoint,
    private val scope: CoroutineScope,
    private val emit: (String) -> Unit,
    // archive#778: true while the daemon is paused. No cloud enumeration starts then: the verb is refused as `paused`
    // and the poll's guarded run is skipped.
    private val paused: () -> Boolean = { false },
) {
    private val log = LoggerFactory.getLogger(EnumerateRpcHandler::class.java)

    private val inFlight = AtomicReference<EnumerateJob?>(null)

    data class EnumerateJob(val id: String, val job: Job)

    fun handle(@Suppress("UNUSED_PARAMETER") connectionId: String, jsonRequest: String): String {
        // gkrost/unidrive-cli#1348: as refresh.run, a top-level `reset` that is not a JSON boolean is refused
        // invalid_reset before anything is reserved; a quoted word used to read as no reset.
        RefreshRpcHandler.Flags.invalidReset(jsonRequest)?.let { return ErrorReply(error = it.token).encode() }
        if (paused()) return PAUSED_REPLY
        val jobId = UUID.randomUUID().toString()
        // Reserve the in-flight slot BEFORE launching (BACKLOG-64 defensive note):
        // a placeholder job is swapped in atomically; if another enumeration already
        // holds the slot, reject as busy without launching.
        val placeholder = EnumerateJob(jobId, Job())
        if (!inFlight.compareAndSet(null, placeholder)) {
            val existing = inFlight.get()
            return ErrorReply(error = "busy", message = "enumeration already running (job_id=${existing?.id})").encode()
        }
        // Only a top-level boolean counts, as for refresh.run: a `reset` nested in another field is no reset.
        val reset = RefreshRpcHandler.Flags.of(jsonRequest).reset
        val launched = scope.launch {
            val terminalEvent =
                try {
                    val result = engine.enumerateRemoteIntoState(reset)
                    if (result.ok && result.skipped && reset) {
                        // archive#1037: another pass held the single-flight flag, so the cursor reset never ran (see RefreshRpcHandler).
                        EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Busy.token, message = RESET_BUSY_MESSAGE).encode()
                    } else if (result.ok) {
                        EnumerateDoneEvent(jobId = jobId, ok = true, upserted = result.upserted, reaped = result.reaped, complete = result.complete).encode()
                    } else {
                        EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(result.error ?: "")).encode()
                    }
                } catch (e: kotlinx.coroutines.CancellationException) {
                    log.info("sync.enumerate cancelled (shutdown): job_id=$jobId")
                    // The view consumer still needs closure: emit the terminal
                    // event here, then rethrow so the job ends cancelled instead
                    // of silently completing.
                    // Encoded outside runCatching, so the encode-site gate (gkrost/unidrive-cli#1332) still fails the test run on an unregistered token; only the emit may fail quietly.
                    val shutdownLine = EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Shutdown.token).encode()
                    runCatching { emit(shutdownLine) }.onFailure { log.debug("enumerate.done for the cancelled run reached no subscriber: job_id=$jobId", it) }
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "sync.enumerate failed: job_id=$jobId ({})", e.nameAndStatus(), LogPath.atDebug(e))
                    EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(e.message ?: "")).encode()
                }
            runCatching { emit(terminalEvent) }
            // The slot is freed after the terminal event, not before (gkrost/unidrive-cli#442).
            inFlight.set(null)
        }
        // Swap the placeholder for the real job, but only if the launched coroutine
        // hasn't already finished and cleared the slot to null — a CAS avoids
        // resurrecting a stale in-flight entry (which would wrongly reject the next
        // request as busy and make awaitInFlight join a completed job).
        inFlight.compareAndSet(placeholder, EnumerateJob(jobId, launched))
        launched.invokeOnCompletion { inFlight.updateAndGet { if (it?.id == jobId) null else it } }
        return EnumerateStartedReply(jobId = jobId).encode()
    }

    /**
     * Run one enumeration through the SAME in-flight guard the `sync.enumerate`
     * verb uses (mount-view-refresh-design.md §5). Returns the result, or null
     * if an enumeration (manual or another poll tick) already holds the guard —
     * the caller (the poll loop) skips this tick rather than overlapping.
     * No terminal event is emitted (this is the in-process poll path, not an
     * RPC reply).
     */
    suspend fun runGuarded(reset: Boolean): EnumerateResult? {
        if (paused()) return null
        val jobId = UUID.randomUUID().toString()
        val placeholder = EnumerateJob(jobId, Job())
        if (!inFlight.compareAndSet(null, placeholder)) return null
        return try {
            engine.enumerateRemoteIntoState(reset)
        } finally {
            inFlight.set(null)
        }
    }

    fun isInFlight(): Boolean = inFlight.get() != null

    fun inFlightJobId(): String? = inFlight.get()?.id

    /** Test hook: join the currently-launched enumeration job, if any. */
    suspend fun awaitInFlight() {
        inFlight.get()?.job?.join()
    }

    companion object {
        private val PAUSED_REPLY = ErrorReply(error = "paused").encode()

        private const val RESET_BUSY_MESSAGE = "another enumeration is running, so the reset was not applied; try again when it has finished"
    }
}
