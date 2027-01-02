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

/** Runs enumeration on [kotlinx.coroutines.Dispatchers.IO] because reap/settle/cursor work is blocking. */
internal class OffLoopEnumeration(
    private val delegate: EnumerationEntryPoint,
) : EnumerationEntryPoint {
    override suspend fun enumerateRemoteIntoState(reset: Boolean): EnumerateResult =
        kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) { delegate.enumerateRemoteIntoState(reset) }
}

/**
 * IPC handler for `sync.enumerate` (docs/dev/specs/mount-view-refresh-design.md §4.1).
 * Serialises runs with an atomic [inFlight] slot so at most one enumeration runs per daemon.
 */
class EnumerateRpcHandler(
    private val engine: EnumerationEntryPoint,
    private val scope: CoroutineScope,
    private val emit: (String) -> Unit,
    private val paused: () -> Boolean = { false },
) {
    private val log = LoggerFactory.getLogger(EnumerateRpcHandler::class.java)

    private val inFlight = AtomicReference<EnumerateJob?>(null)

    data class EnumerateJob(val id: String, val job: Job)

    fun handle(@Suppress("UNUSED_PARAMETER") connectionId: String, jsonRequest: String): String {
        RefreshRpcHandler.Flags.invalidReset(jsonRequest)?.let { return ErrorReply(error = it.token).encode() }
        if (paused()) return PAUSED_REPLY
        val jobId = UUID.randomUUID().toString()
        // Reserve the slot before launching so concurrent requests cannot race into launch.
        val placeholder = EnumerateJob(jobId, Job())
        if (!inFlight.compareAndSet(null, placeholder)) {
            val existing = inFlight.get()
            return ErrorReply(error = "busy", message = "enumeration already running (job_id=${existing?.id})").encode()
        }
        val reset = RefreshRpcHandler.Flags.of(jsonRequest).reset
        val launched = scope.launch {
            val terminalEvent =
                try {
                    val result = engine.enumerateRemoteIntoState(reset)
                    if (result.ok && result.skipped && reset) {
                        EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Busy.token, message = RESET_BUSY_MESSAGE).encode()
                    } else if (result.ok) {
                        EnumerateDoneEvent(jobId = jobId, ok = true, upserted = result.upserted, reaped = result.reaped, complete = result.complete).encode()
                    } else {
                        EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(result.error ?: "")).encode()
                    }
                } catch (e: kotlinx.coroutines.CancellationException) {
                    log.info("sync.enumerate cancelled (shutdown): job_id=$jobId")
                    // Encode outside runCatching so token-registration checks still see it.
                    val shutdownLine = EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Shutdown.token).encode()
                    runCatching { emit(shutdownLine) }.onFailure { log.debug("enumerate.done for the cancelled run reached no subscriber: job_id=$jobId", it) }
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(log, "sync.enumerate failed: job_id=$jobId ({})", e.nameAndStatus(), LogPath.atDebug(e))
                    EnumerateDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.ProviderError.token, message = UrlRedaction.redact(e.message ?: "")).encode()
                }
            runCatching { emit(terminalEvent) }
            // Free the slot only after the terminal event has been emitted.
            inFlight.set(null)
        }
        // CAS avoids resurrecting a stale entry if the launched job already completed and cleared the slot.
        inFlight.compareAndSet(placeholder, EnumerateJob(jobId, launched))
        launched.invokeOnCompletion { inFlight.updateAndGet { if (it?.id == jobId) null else it } }
        return EnumerateStartedReply(jobId = jobId).encode()
    }

    /** Runs one enumeration under the same [inFlight] guard; returns null if already running or paused. */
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
