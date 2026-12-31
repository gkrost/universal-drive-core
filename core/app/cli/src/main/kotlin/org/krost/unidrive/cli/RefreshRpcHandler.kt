package org.krost.unidrive.cli

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.engine.EnumerationEntryPoint
import org.krost.unidrive.engine.RemoteEnumeration
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.isTrue
import org.krost.unidrive.ipc.EnumerateStartedReply
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.RefreshDoneEvent
import org.krost.unidrive.nameAndStatus
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.IpcServer
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.purgeTombstones
import org.krost.unidrive.sync.resetKeepingPendingReporting
import org.slf4j.LoggerFactory

/**
 * IPC verb `refresh.run` (spec §4.2 of unidrive-daemon-design.md). Replies `{"ok":true,"job_id":"<uuid>"}` at
 * once, or refuses and starts nothing (`invalid_reset`, `invalid_force_delete`, `paused`, `busy`); events
 * stream over sync.subscribe. At most one refresh in flight (I6). `reset: true` without a mount client clears
 * state.db, keeping rows with pending or unseen local edits; with one it only clears the delta cursor. The
 * terminal event is best-effort: clients treat socket EOF as `refresh.done error=shutdown`.
 */
@Suppress("LongParameterList") // one seam per parameter, as on DaemonRuntime
class RefreshRpcHandler(
    private val ipcServer: IpcServer,
    private val engine: EnumerationEntryPoint,
    private val db: StateDatabase,
    private val scope: CoroutineScope,
    // null on a mount profile.
    private val mirror: MirrorRefresh? = null,
    // A mount profile takes the one-way enumerate path (docs/dev/specs/mount-view-refresh-design.md §4).
    private val mountProfile: () -> Boolean = { false },
    // Upload queued or in flight: a reset keeps that row.
    private val uploadInFlight: (path: String) -> Boolean = { false },
    // A refresh enumerates the cloud, so it is refused as `paused` and reserves nothing.
    private val paused: () -> Boolean = { false },
    // Injectable for tests.
    private val emit: (String) -> Unit = ipcServer::emit,
    // Runs after a refresh that ran (not refused or failed): the quota snapshot is fetched.
    private val afterRun: suspend () -> Unit = {},
) {
    private val log = LoggerFactory.getLogger(RefreshRpcHandler::class.java)

    private val inFlight = AtomicReference<RefreshJob?>(null)

    data class RefreshJob(val id: String, val job: Job)

    /** Returns the synchronous reply; an accepted body runs on [scope]. */
    fun handle(@Suppress("UNUSED_PARAMETER") connectionId: String, jsonRequest: String): String {
        Flags.invalid(jsonRequest)?.let { return ErrorReply(error = it.token).encode() }
        if (paused()) return ErrorReply(error = IpcErrorTokens.Paused.token).encode()
        val jobId = UUID.randomUUID().toString()
        // Reserve the slot with a placeholder BEFORE launching, so a concurrent request cannot slip through.
        val placeholder = RefreshJob(jobId, Job())
        if (!inFlight.compareAndSet(null, placeholder)) {
            val existing = inFlight.get()
            return ErrorReply(error = IpcErrorTokens.Busy.token, message = "refresh already running (job_id=${existing?.id})").encode()
        }
        // Only top-level JSON booleans count; other fields are ignored (the RPC contract is append-only).
        val (reset, forceDelete) = Flags.of(jsonRequest)
        val mounted = mountProfile()
        val launched =
            try {
                scope.launch {
                    val terminalEvent = try {
                        if (mounted) {
                            mountedRefresh(jobId, reset, forceDelete)
                        } else {
                            // Blocking work, off the caller's dispatcher.
                            kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
                                // Nothing is cleared where no reconcile can rebuild it.
                                val reconcile = checkNotNull(mirror) { "this profile has no mirror engine to reconcile with" }
                                if (reset) {
                                    // Keep what a reset cannot rebuild from the cloud: pending uploads and unseen local edits (a write can precede
                                    // its upload bookkeeping). Same rule as the enumeration's.
                                    val keepGuards = RemoteEnumeration.ReapGuards(uploadInFlight, reconcile.cachePathOf)
                                    val report =
                                        db.resetKeepingPendingReporting(rewrite = false) { row ->
                                            keepGuards.holdsUnsyncedEdit(row.path, row)
                                        }
                                    log.info(
                                        "refresh.run reset=true: cleared state.db ({}; the kept rows hold unsynced content) " +
                                            "before re-enumerating: job_id={}",
                                        report.summary(),
                                        jobId,
                                    )
                                }
                                reconcile.syncOnce(true, false)
                            }
                            RefreshDoneEvent(jobId = jobId, ok = true).encode()
                        }
                    } catch (e: kotlinx.coroutines.CancellationException) {
                        log.info("refresh.run cancelled (shutdown): job_id=$jobId")
                        // Subscribers need closure: emit, then rethrow so the job ends cancelled. Encoded outside runCatching, so the
                        // encode-site gate still fails tests on an unregistered token.
                        val shutdownLine = RefreshDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Shutdown.token).encode()
                        runCatching { emit(shutdownLine) }.onFailure { log.debug("refresh.done for the cancelled run reached no subscriber: job_id=$jobId", it) }
                        throw e
                    } catch (e: Exception) {
                        LogPath.warn(log, "refresh.run failed: job_id=$jobId ({})", e.nameAndStatus(), LogPath.atDebug(e))
                        // Scope and empty-local guards: not provider failures.
                        val token = if (e is IllegalStateException) IpcErrorTokens.EngineGuard.token else IpcErrorTokens.ProviderError.token
                        RefreshDoneEvent(jobId = jobId, ok = false, error = token, message = e.message?.let(UrlRedaction::redact) ?: "").encode()
                    }
                    // emit() is a non-blocking trySend.
                    runCatching { emit(terminalEvent) }
                    // Free the slot only now, or a new request's client would read this refresh.done as its own.
                    inFlight.set(null)
                    // Launched on [scope], after the terminal event and without holding the slot.
                    if (terminalEvent.asJsonObjectOrNull()?.isTrue("ok") == true) scope.launch { afterRun() }
                }
            } catch (t: Throwable) {
                // launch failed: release the slot.
                inFlight.compareAndSet(placeholder, null)
                throw t
            }
        // CAS, so a job that already finished is not put back.
        inFlight.compareAndSet(placeholder, RefreshJob(jobId, launched))
        // A cancelled or Error-failed job still frees its slot.
        launched.invokeOnCompletion { inFlight.updateAndGet { if (it?.id == jobId) null else it } }
        return EnumerateStartedReply(jobId = jobId).encode()
    }

    // The mount-view arm.
    private suspend fun mountedRefresh(jobId: String, reset: Boolean, forceDelete: Boolean): String {
        // enumerateRemoteIntoState clears only the cursor on `reset` (resetAll would empty the view if the gather then
        // failed). It cannot delete remote content, so say force_delete was ignored.
        log.info("refresh.run routed to enumerate (mount client connected): job_id=$jobId reset=$reset")
        // Provider failures come back as ok=false, not a throw. A plain refresh that meets a running pass waits for it
        // (bounded by JOIN_MAX_WAIT_MS); a reset does not and stays skipped.
        val result =
            kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
                if (reset) resetEnumerate(jobId) else engine.enumerateOrJoin(false)
            }
        return if (result.ok && result.skipped && reset) {
            // The cursor reset never ran: "done" would leave a poisoned cursor in place.
            log.info("refresh.run reset skipped: another enumeration is running: job_id=$jobId")
            RefreshDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.Busy.token, message = RESET_BUSY_MESSAGE).encode()
        } else if (result.ok) {
            RefreshDoneEvent(jobId = jobId, ok = true, forceDeleteIgnored = forceDelete).encode()
        } else {
            LogPath.warn(log, "refresh.run enumerate failed: job_id=$jobId error={}", LogPath.atDebug(result.error))
            RefreshDoneEvent(jobId = jobId, ok = false, error = IpcErrorTokens.ProviderError.token, message = result.error?.let(UrlRedaction::redact) ?: "").encode()
        }
    }

    // A reset also drops unreferenced tombstones, never an alive row, so the view stays; pages are rewritten at the next start.
    private suspend fun resetEnumerate(jobId: String): EnumerateResult {
        val result = engine.enumerateRemoteIntoState(true)
        // Only for a reset that ran.
        if (result.ok && !result.skipped) log.info("refresh.run reset=true: purged {} tombstone(s): job_id={}", db.purgeTombstones(Instant.now()), jobId)
        return result
    }

    fun isInFlight(): Boolean = inFlight.get() != null
    fun inFlightJobId(): String? = inFlight.get()?.id

    suspend fun awaitInFlight() {
        inFlight.get()?.job?.join()
    }

    /**
     * A flag is set only by a top-level JSON `true`. `refresh.run` first refuses non-booleans ([invalid]);
     * `sync.enumerate` does so for `reset` ([invalidReset]).
     */
    internal data class Flags(val reset: Boolean, val forceDelete: Boolean) {
        companion object {
            fun of(jsonRequest: String): Flags {
                val body = jsonRequest.asJsonObjectOrNull() ?: return Flags(reset = false, forceDelete = false)
                return Flags(reset = body.isTrue("reset"), forceDelete = body.isTrue("force_delete"))
            }

            /** Refusal of a `reset` / `force_delete` that is not a JSON boolean, or null. */
            fun invalid(jsonRequest: String): IpcErrorTokens? {
                val body = jsonRequest.asJsonObjectOrNull() ?: return null
                return when {
                    notBoolean(body, "reset") -> IpcErrorTokens.InvalidReset
                    notBoolean(body, "force_delete") -> IpcErrorTokens.InvalidForceDelete
                    else -> null
                }
            }

            /** [invalid] without the force_delete half. */
            fun invalidReset(jsonRequest: String): IpcErrorTokens? {
                val body = jsonRequest.asJsonObjectOrNull() ?: return null
                return if (notBoolean(body, "reset")) IpcErrorTokens.InvalidReset else null
            }

            private fun notBoolean(body: JsonObject, key: String): Boolean =
                body[key]?.let { it.strictBooleanOrNull() == null } == true
        }
    }

    companion object {
        /** `busy` message of a reset that met a running enumeration. */
        internal const val RESET_BUSY_MESSAGE: String =
            "another enumeration is running, so the reset was not applied; try again when it has finished"
    }
}
