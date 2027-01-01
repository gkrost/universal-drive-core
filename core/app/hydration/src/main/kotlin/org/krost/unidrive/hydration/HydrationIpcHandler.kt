package org.krost.unidrive.hydration

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.serialization.json.Json
import org.krost.unidrive.hydration.DeleteSweepAuthorizations.DeleteSweepAuth
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.ipc.CancelledReply
import org.krost.unidrive.ipc.ClearedReply
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.HandleStatusReply
import org.krost.unidrive.ipc.LastSyncedReply
import org.krost.unidrive.ipc.LocateReply
import org.krost.unidrive.ipc.MatchesLocalReply
import org.krost.unidrive.ipc.MkdirReply
import org.krost.unidrive.ipc.NotEmptyReply
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.ipc.ParentGoneResolvedReply
import org.krost.unidrive.ipc.SpentReply
import org.krost.unidrive.ipc.StatReply
import org.krost.unidrive.ipc.WriteAttemptItem
import org.krost.unidrive.ipc.WriteAttemptsReply
import org.krost.unidrive.sync.PathNormalizer
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Translates IpcServer JSON lines into [Hydration] calls and back, for the verbs of [VERBS]. The connection id of the
 * Hydration API is the server's opaque per-client id. The wire protocol is docs/dev/specs/ipc-write-protocol.md.
 */
class HydrationIpcHandler(
    private val hydration: Hydration,
    // The random part of the write-handle ids this daemon run issues; a seam for the contract corpus.
    handleIdRun: String = randomHandleIdRun(),
    // Where first spellings persist across a daemon restart; null = in memory only (tests).
    spellingsStore: NameSpellingStore? = null,
    // Released-hold progress for daemon.status; null = untracked, and a marked delete answers as usual.
    private val deleteSweep: DeleteSweepProgress? = null,
    // Held-delete sweep authorisations; null = none, and the deletes.sweep_* verbs answer unsupported.
    private val sweeps: DeleteSweepAuthorizations? = null,
    // True under `require_presence = "destructive"`: a marked delete without a `sweep_id` is refused sweep_required.
    private val markedDeleteNeedsSweep: Boolean = false,
    // Clock of the outcome table; a test seam.
    private val nowMs: () -> Long = System::currentTimeMillis,
    // How long an async read's outcome may take to reach the fan-out; a test seam.
    asyncDeliveryTimeoutMs: Long = AsyncOpenReads.DELIVERY_TIMEOUT_MS,
) {
    private val outcomes = OutcomeTable(nowMs)

    // Write-handle ids the daemon issues. No client can name one (reservedHandleId), so one client's close never
    // releases another's handle.
    private val issuedHandlePrefix = "$ISSUED_HANDLE_PREFIX$handleIdRun-"
    private val issuedHandles = AtomicLong()

    // open_write ids whose reply has not been returned, by connection and path. openForWrite registers the id and then
    // waits for a queue slot, so a retry can arrive before the client ever saw the id; it must not open a second one.
    private val unansweredOpenWrite = ConcurrentHashMap<String, String>()

    private fun issueHandleId(): String = issuedHandlePrefix + issuedHandles.incrementAndGet()

    // Also names this run's event stream: seq restarts with the daemon.
    private val runId = handleIdRun

    private val stream = HydrationEventStream(runId) { event, line ->
        if (event is HydrationEvent.Completed && event.handleId.isNotEmpty()) outcomes.record(event.handleId, line)
    }

    private val asyncReads = AsyncOpenReads(hydration, asyncDeliveryTimeoutMs) { stream.dispatch(it) }

    // Connections that have used a hydration verb: the FUSE co-daemon serving this profile. The refresh CLI uses other
    // verbs, so no transient CLI connection gets in.
    private val mountConnections = ConcurrentHashMap.newKeySet<String>()

    /** True when a connection has subscribed (`hydration.subscribe`). */
    fun hasSubscribers(): Boolean = stream.hasSubscribers()

    /**
     * True when a mount client is connected (any hydration verb so far); routes `refresh.run` to the one-way enumerate
     * (mount-view-refresh-design.md §4). True only once the kernel first accesses the mount.
     */
    fun hasActiveMountConnection(): Boolean = mountConnections.isNotEmpty()

    /** What keeps [connectionId] open while idle: a subscription, an open handle or an async read. */
    fun holdsConnectionState(connectionId: String): Boolean =
        stream.isSubscribed(connectionId) || hydration.holdsHandles(connectionId) || asyncReads.holds(connectionId)

    /**
     * Production wiring: the scope for the subscriber writers and the line writer. The daemon also hooks
     * [onSubscriberDisconnect] to the connection-close listener.
     */
    fun start(scope: CoroutineScope, writer: suspend (connectionId: String, line: String) -> Boolean) {
        nfcWins.scope = scope
        asyncReads.scope = scope
        stream.start(scope, writer)
    }

    /** How the daemon closes the connection of a subscriber that fell behind; unset, it is only dropped. */
    fun onSubscriberDisconnected(closeConnection: (connectionId: String) -> Unit) = stream.onSubscriberDisconnected(closeConnection)

    /** Fans an event out to every subscriber. */
    fun dispatchEvent(event: HydrationEvent) {
        if (asyncReads.intercept(event)) return // an async read sends its own completed, with what it served
        stream.dispatch(event)
        nfcWins.landed(event)
    }

    /** Called for every connection that closes, subscriber or not. Idempotent. */
    fun onSubscriberDisconnect(connectionId: String) {
        mountConnections.remove(connectionId)
        val prefix = "$connectionId\u0000"
        unansweredOpenWrite.keys.removeIf { it.startsWith(prefix) }
        asyncReads.connectionClosed(connectionId)
        stream.remove(connectionId)
    }

    /** The subscribe reply is on the wire: a subscriber holding a replay may start streaming it. */
    fun onSubscribeReplyWritten(connectionId: String) = stream.onReplyWritten(connectionId)

    companion object {
        // Matches the extraBufferCapacity of HydrationImpl's upstream SharedFlow.
        const val SUBSCRIBER_QUEUE_CAPACITY = 64

        // How long and how many outcomes `hydration.handle_status` can answer.
        val OUTCOME_TTL_MS: Long get() = OutcomeTable.OUTCOME_TTL_MS
        val OUTCOME_CAP: Int get() = OutcomeTable.OUTCOME_CAP

        // Outcomes one subscriber's queue keeps before it is disconnected: a memory bound; [fellBehindRing] acts first.
        const val SUBSCRIBER_TERMINAL_HARD_CAP = 1024
        const val SUBSCRIBER_REPLAY_HEADROOM = 64 // events of room before the ring evicts what a stalled subscriber needs

        // Events a `since_seq` subscribe can catch up on; progress is not counted, it is never replayed.
        const val REPLAY_CAPACITY = 1024

        // Issued write-handle ids are dh-<12 hex of this run>-<n>.
        const val ISSUED_HANDLE_PREFIX = "dh-"
        private const val INVALID_HANDLE_ID = "invalid_handle_id"
        private const val HANDLE_ID_RUN_BYTES = 6

        private fun randomHandleIdRun(): String =
            java.util.HexFormat.of().formatHex(ByteArray(HANDLE_ID_RUN_BYTES).also { java.security.SecureRandom().nextBytes(it) })

        // Registered on IpcServer at startup; the contract suite checks dispatch coverage.
        val VERBS: List<String> = listOf(
            "hydration.open_read",
            "hydration.open_write",
            "hydration.open_write_begin",
            "hydration.close_read",
            "hydration.close_handle",
            "hydration.hydrate",
            "hydration.dehydrate",
            "hydration.subscribe",
            "hydration.last_synced",
            "hydration.matches_local",
            "hydration.list",
            "hydration.stat",
            LOCATE,
            "hydration.mkdir",
            "hydration.unlink",
            "hydration.rmdir",
            DeleteSweepAuthorizations.BEGIN,
            DeleteSweepAuthorizations.ADD,
            DeleteSweepAuthorizations.CANCEL,
            "hydration.create",
            "hydration.rename",
            "hydration.cancel",
            HANDLE_STATUS,
            REFUSE_NAME,
            VIEW_PAGE,
            PARENT_GONE_RESOLVE,
            ATTEMPTS,
            ATTEMPTS_DROP,
        )

        /** Also the daemon.status capability, as are [REFUSE_NAME], [PARENT_GONE_RESOLVE] and [LOCATE]. */
        const val HANDLE_STATUS = "hydration.handle_status"

        /** The begun writes the daemon still holds, and the drop of one by its id and revision (ipc-write-protocol.md 3.3). */
        const val ATTEMPTS = "uploads.attempts"
        const val ATTEMPTS_DROP = "uploads.attempts.drop"

        /** A file the client does not upload because of its twin, recorded and cleared. */
        const val REFUSE_NAME = "hydration.refuse_name"

        /** What to do with the uploads refused because their cloud folder is gone. */
        const val PARENT_GONE_RESOLVE = "uploads.parent_gone.resolve"

        /** One page of a read-only view for a front-end's own list. */
        const val VIEW_PAGE = "view.page"

        /** Where the items with the given remote ids are now. */
        const val LOCATE = "hydration.locate"

        /** Read-only provider verbs the IPC server cancels when their client goes away mid-request. */
        val CANCEL_ON_PEER_GONE_VERBS: List<String> = listOf(LOCATE)

        // A client's reconciler checks tens to hundreds of ids at a time.
        const val LOCATE_MAX_IDS = 5000

        // The maximum is the most a provider's route answers.
        private const val VIEW_PAGE_DEFAULT_LIMIT = 50
        private const val VIEW_PAGE_MAX_LIMIT = 1000
    }
    suspend fun handle(connectionId: String, jsonRequest: String): String {
        val request = HydrationRequest.parse(jsonRequest) ?: return reply(ok = false, error = "missing_verb")
        val verb = request.string("verb") ?: return reply(ok = false, error = "missing_verb")
        // Marks a live mount client; a page of a view comes from a status UI's list, not from a mount.
        if (verb != VIEW_PAGE) mountConnections.add(connectionId)
        return try {
            nfcWins.around(verb, request.string("path")) { dispatch(connectionId, verb, request, jsonRequest) }
        } catch (_: InvalidLogicalPath) {
            reply(ok = false, error = HydrationError.INVALID_PATH_TOKEN)
        }
    }

    private suspend fun dispatch(
        connectionId: String,
        verb: String,
        request: HydrationRequest,
        line: String,
    ): String {
        return when (verb) {
            "hydration.open_read" -> {
                val handleId = request.string("handle_id") ?: return reply(ok = false, error = "missing_handle_id")
                if (reservedHandleId(handleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // Refused when not booleans, never read as a synchronous request.
                request.openReadFlagError()?.let { return reply(ok = false, error = it) }
                if (request.bool("async") == true) return asyncReads.start(connectionId, handleId, path, stream = request.bool("stream") == true)
                when (val r = hydration.openForRead(connectionId, handleId, path)) {
                    is OpenResult.Ok -> openOkReply(r)
                    is OpenResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.open_write" -> {
                // handle_id is optional: absent, the daemon issues one and answers it.
                val clientHandleId = request.string("handle_id")
                if (reservedHandleId(clientHandleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val cache = request.string("cache_path") ?: return reply(ok = false, error = "missing_cache_path")
                if (cache.isEmpty()) return reply(ok = false, error = "missing_cache_path")
                // Hydration accepts it only inside the profile's hydration cache folder.
                val cachePath =
                    try {
                        Paths.get(cache)
                    } catch (_: InvalidPathException) {
                        return reply(ok = false, error = HydrationError.INVALID_PATH_TOKEN)
                    }
                // Without base_etag (or a row token) the upload is unconditional.
                val baseEtag = request.string("base_etag")
                val (mtimeMillis, mtimeRefusal) = clientSetTimeOf(request)
                mtimeRefusal?.let { return reply(ok = false, error = it) }
                val unansweredKey = "$connectionId\u0000$path"
                if (clientHandleId == null) retryIssuedOpenWriteReply(connectionId, path, cachePath)?.let { return it }
                val handleId = clientHandleId ?: issueHandleId()
                if (clientHandleId == null) unansweredOpenWrite[unansweredKey] = handleId
                try {
                    val r = claimed(rawPath(request, "path"), { it is OpenResult.Failed }) {
                        hydration.openForWrite(connectionId, handleId, path, cachePath, baseEtag, mtimeMillis)
                    } ?: return nfcWins.clashReply(rawPath(request, "path"))
                    when (r) {
                        is OpenResult.Ok -> openOkReply(r, issuedHandleId = handleId.takeIf { clientHandleId == null })
                        is OpenResult.Failed -> reply(ok = false, error = r.error)
                    }
                } finally {
                    if (clientHandleId == null) unansweredOpenWrite.remove(unansweredKey, handleId)
                }
            }
            "hydration.open_write_begin" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // With handle_id this is a live O_TRUNC open; without, a one-shot truncate that registers nothing.
                val handleId = request.string("handle_id")
                if (reservedHandleId(handleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val r = claimed(rawPath(request, "path"), { it is OpenResult.Failed }) {
                    hydration.openWriteBegin(connectionId, path, handleId)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    is OpenResult.Ok -> openOkReply(r)
                    is OpenResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.close_read", "hydration.close_handle" -> {
                val handleId = request.string("handle_id") ?: return reply(ok = false, error = "missing_handle_id")
                asyncReads.cancelHandle(connectionId, handleId) // a pending async read ends cancelled
                if (verb == "hydration.close_read") hydration.closeReadHandle(connectionId, handleId) else hydration.closeHandle(connectionId, handleId)
                reply(ok = true)
            }
            "hydration.hydrate" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // The connection is passed so that its close ends the wait.
                when (val r = hydration.hydrate(path, connectionId)) {
                    HydrateResult.Ok -> reply(ok = true)
                    is HydrateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.dehydrate" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.dehydrate(path)) {
                    DehydrateResult.Ok -> reply(ok = true)
                    DehydrateResult.Busy -> reply(ok = false, error = "busy")
                    is DehydrateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.last_synced" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.lastSynced(path)) {
                    is LastSyncedResult.Ok -> LastSyncedReply(mtimeMs = r.mtimeEpochMillis).encode()
                    is LastSyncedResult.Unknown -> reply(ok = false, error = r.reason)
                }
            }
            "hydration.matches_local" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val local = request.string("local_path")
                if (local.isNullOrEmpty()) return reply(ok = false, error = "missing_local_path")
                // MountEngine.contentMatchesLocal decides whether it is absolute; a string that is no path stops here.
                val localPath =
                    try {
                        Paths.get(local)
                    } catch (_: InvalidPathException) {
                        return reply(ok = false, error = "invalid_local_path")
                    }
                when (val r = hydration.matchesLocal(path, localPath)) {
                    is MatchesLocalResult.Same -> MatchesLocalReply(result = "same", method = r.method).encode()
                    is MatchesLocalResult.Differs -> MatchesLocalReply(result = "differs", method = r.method).encode()
                    is MatchesLocalResult.Unknown -> MatchesLocalReply(result = "unknown", reason = r.reason).encode()
                    is MatchesLocalResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.list" -> listReply(request)
            PARENT_GONE_RESOLVE -> parentGoneResolveReply(request)
            ATTEMPTS -> writeAttemptsReply()
            ATTEMPTS_DROP -> dropAttemptReply(request)
            "hydration.stat" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                when (val r = hydration.stat(path)) {
                    is StatResult.Ok -> StatReply(entry = r.entry.toWire()).encode()
                    is StatResult.Unknown -> reply(ok = false, error = r.reason)
                    is StatResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.mkdir" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // "parents":true is mkdir -p; a folder that is there answers as existed.
                val parents = request.bool("parents") == true
                val r = claimed(rawPath(request, "path"), { it is MkdirResult.ParentNotFound || it is MkdirResult.Failed || (!parents && it is MkdirResult.Existed) }) {
                    if (parents) hydration.mkdirParents(path) else hydration.mkdir(path)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    MkdirResult.Ok -> MkdirReply().encode()
                    MkdirResult.Existed -> if (parents) MkdirReply(existed = true).encode() else reply(ok = false, error = "path_exists")
                    MkdirResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    is MkdirResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.unlink" -> unlinkVerb(request)
            "hydration.rmdir" -> rmdirVerb(request)
            "hydration.create" -> {
                // As open_write's: absent, the reply carries the issued id.
                val clientHandleId = request.string("handle_id")
                if (reservedHandleId(clientHandleId)) return reply(ok = false, error = INVALID_HANDLE_ID)
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                val handleId = clientHandleId ?: issueHandleId()
                val r = claimed(
                    rawPath(request, "path"),
                    { it is CreateResult.ParentNotFound || it is CreateResult.PathExists || it is CreateResult.Failed },
                    makesParents = request.bool("create_parents") == true,
                ) {
                    if (request.bool("create_parents") == true) hydration.createCreatingParents(connectionId, handleId, path) else hydration.create(connectionId, handleId, path)
                } ?: return nfcWins.clashReply(rawPath(request, "path"))
                when (r) {
                    is CreateResult.Ok -> r.toWire().encode()
                    CreateResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    CreateResult.PathExists -> reply(ok = false, error = "path_exists")
                    is CreateResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            LOCATE -> locateReply(request)
            DeleteSweepAuthorizations.BEGIN -> sweeps?.beginVerb(line) ?: reply(ok = false, error = "unsupported")
            DeleteSweepAuthorizations.ADD -> sweeps?.addVerb(line) ?: reply(ok = false, error = "unsupported")
            DeleteSweepAuthorizations.CANCEL -> sweeps?.cancelVerb(line) ?: reply(ok = false, error = "unsupported")
            REFUSE_NAME -> {
                // Not guarded by name_clash: two spellings of one name are exactly what this verb reports.
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                if (request.bool("clear") == true) {
                    return ClearedReply(cleared = hydration.clearNameRefusal(path)).encode()
                }
                when (val r = hydration.refuseName(path, request.string("sibling")?.takeIf { it.isNotEmpty() })) {
                    RefuseNameResult.Ok -> reply(ok = true)
                    RefuseNameResult.InCloud -> reply(ok = false, error = "path_exists")
                    RefuseNameResult.PathIsFolder -> reply(ok = false, error = "path_is_folder")
                    RefuseNameResult.ParentNotFound -> reply(ok = false, error = "parent_not_found")
                    is RefuseNameResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.rename" -> {
                val oldPath = pluckPath(request, "old_path") ?: return reply(ok = false, error = "missing_old_path")
                val newPath = pluckPath(request, "new_path") ?: return reply(ok = false, error = "missing_new_path")
                // replace is OPTIONAL (default false): POSIX overwrite-if-exists.
                val replace = request.bool("replace") ?: false
                // The old path's spelling is only checked, the new one's is claimed.
                nameClash(rawPath(request, "old_path"))?.let { return it }
                // Every non-Ok result gives the claim back: these are not RenameResult.Failed.
                val r = claimed(rawPath(request, "new_path"), { it !is RenameResult.Ok }, makesParents = request.bool("create_parents") == true) {
                    if (request.bool("create_parents") == true) hydration.renameCreatingParents(oldPath, newPath, replace) else hydration.rename(oldPath, newPath, replace)
                } ?: return nfcWins.clashReply(rawPath(request, "new_path"))
                when (r) {
                    is RenameResult.Ok -> {
                        spellings.forget(rawPath(request, "old_path"))
                        reply(ok = true)
                    }
                    RenameResult.OldPathNotFound -> reply(ok = false, error = "old_path_not_found")
                    RenameResult.NewParentNotFound -> reply(ok = false, error = "new_parent_not_found")
                    RenameResult.NewPathExists -> reply(ok = false, error = "new_path_exists")
                    is RenameResult.Failed -> reply(ok = false, error = r.error)
                }
            }
            "hydration.cancel" -> {
                val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
                // Idempotent: cancelled=false means nothing was in flight. With handle_id only that open_read stops
                // waiting; uploads are untouched.
                val handleId = request.string("handle_id")
                val async = asyncReads.cancel(path, handleId) // also before the read waits for a download
                val cancelled =
                    if (handleId != null) {
                        hydration.cancelDownload(path, handleId)
                    } else {
                        val upload = hydration.cancelUpload(path)
                        hydration.cancelDownload(path) || upload
                    }
                CancelledReply(cancelled = cancelled || async).encode()
            }
            HANDLE_STATUS -> {
                val handleId = request.string("handle_id")
                if (handleId.isNullOrEmpty()) return reply(ok = false, error = "missing_handle_id")
                val line = outcomes.lookup(handleId)
                if (line == null) {
                    // Still running, never seen by this daemon run, or aged out.
                    HandleStatusReply(state = "unknown").encode()
                } else {
                    HandleStatusReply(state = "done", completed = Json.parseToJsonElement(line)).encode()
                }
            }
            "hydration.subscribe" -> {
                // since_seq (with the run_id it was read in) asks for the events after it first.
                val sinceSeq = request.wholeNumber("since_seq")
                if (request.has("since_seq") && sinceSeq == null) return reply(ok = false, error = "invalid_since_seq")
                val clientRunId = request.string("run_id")
                if (sinceSeq != null && clientRunId.isNullOrEmpty()) return reply(ok = false, error = "missing_run_id")
                stream.subscribe(connectionId, sinceSeq, clientRunId)
            }
            VIEW_PAGE -> viewPage(request)
            else -> reply(ok = false, error = "unknown_verb")
        }
    }

    // A retry of an issued-id open_write whose reply is still out gets the same id. Null: the verb must run.
    private fun retryIssuedOpenWriteReply(connectionId: String, path: String, cachePath: Path): String? {
        val pending = unansweredOpenWrite["$connectionId\u0000$path"] ?: return null
        // Unregistered means the open has not passed its refusals: the retry runs the verb instead.
        if (!hydration.hasRegisteredWriteHandle(connectionId, pending, path)) return null
        return openOkReply(OpenResult.Ok(cachePath), issuedHandleId = pending)
    }

    // {folder, action: "recreate" | "keep_local"}. Removing the local copies is the client's job (its mass-delete guard).
    private suspend fun parentGoneResolveReply(request: HydrationRequest): String {
        val folder = request.string("folder")?.takeIf { it.isNotEmpty() } ?: return reply(ok = false, error = "missing_folder")
        val action = ParentGoneAction.fromWire(request.string("action")) ?: return reply(ok = false, error = "invalid_action")
        val impl = hydration as? HydrationImpl ?: return reply(ok = false, error = "unsupported")
        return when (val r = ParentGoneResolver(impl).resolve(folder, action)) {
            is ParentGoneResolution.Offered -> ParentGoneResolvedReply(folder = folder, action = action.wire, offered = r.rows).encode()
            is ParentGoneResolution.Acknowledged -> ParentGoneResolvedReply(folder = folder, action = action.wire, acknowledged = r.rows).encode()
            ParentGoneResolution.FolderUnknown -> reply(ok = false, error = "folder_unknown")
            ParentGoneResolution.NotParentGone -> reply(ok = false, error = "not_parent_gone")
            is ParentGoneResolution.CreateFailed -> ErrorReply(error = "create_failed", message = UrlRedaction.redact(r.reason)).encode()
        }
    }

    private fun writeAttemptsReply(): String {
        val report = hydration.writeAttempts()
        fun List<WriteAttemptReport.Attempt>.wire() = map { WriteAttemptItem(it.id, it.rev, it.path, it.state, it.reason, it.base, it.startedAtMs, it.bytes, it.file) }
        return WriteAttemptsReply(accepted = report.accepted.wire(), acceptedMore = report.acceptedMore, recoverable = report.recoverable.wire(), recoverableMore = report.recoverableMore).encode()
    }

    // {attempt_id, rev}: the revision the listing gave; an attempt changed since then is stale, an in-flight one is busy.
    private suspend fun dropAttemptReply(request: HydrationRequest): String {
        val id = request.string("attempt_id")?.takeIf { it.isNotEmpty() } ?: return reply(ok = false, error = "missing_attempt_id")
        val rev = request.wholeNumber("rev")
        if (request.has("rev") && (rev == null || rev !in 1..Int.MAX_VALUE.toLong())) return reply(ok = false, error = "invalid_rev")
        return when (hydration.dropWriteAttempt(id, rev?.toInt())) {
            DropAttemptResult.Dropped -> reply(ok = true)
            DropAttemptResult.Unknown -> reply(ok = false, error = "unknown_attempt")
            DropAttemptResult.Stale -> reply(ok = false, error = "stale_attempt")
            DropAttemptResult.Busy -> reply(ok = false, error = "busy")
        }
    }

    // Generic answers provider_error with its redacted text in `message`.
    private fun reply(ok: Boolean, error: HydrationError): String =
        if (ok) OkReply().encode() else error.toWire().encode()

    // ok = false without a token is a bug and fails loudly.
    private fun reply(ok: Boolean, error: String? = null): String =
        if (ok) OkReply().encode() else ErrorReply(error = UrlRedaction.redact(checkNotNull(error))).encode()

    // `reason` and `child` let a client tell a child it never saw (never retry) from a provider that still lists
    // just-trashed children (retry).
    private fun notEmptyReply(r: RmdirResult.NotEmpty): String = NotEmptyReply(reason = r.reason, child = r.child).encode()

    private fun openOkReply(r: OpenResult.Ok, issuedHandleId: String? = null): String = r.toWire(issuedHandleId).encode()

    // No client may hold an id with the daemon's prefix.
    private fun reservedHandleId(handleId: String?): Boolean = handleId != null && handleId.startsWith(ISSUED_HANDLE_PREFIX)

    // The one point where logical co-daemon paths enter: NFC like the stored rows (an NFD name would miss the cloud
    // object and the cache file), then validated. Not for `cache_path` (a local path) or `prefix` (StateDatabase
    // normalises it).
    private fun pluckPath(request: HydrationRequest, key: String): String? =
        request.string(key)?.let { requireLogicalPath(PathNormalizer.nfc(it)) }

    // Spellings are tracked on the path as the client sent it, before NFC.
    private val spellings = NameSpellings(spellingsStore)
    private val nfcWins = NfcSpellingWins(spellings, hydration)

    private fun rawPath(request: HydrationRequest, key: String): String = request.string(key).orEmpty()

    // The sweep check runs before anything is claimed or deleted.
    private suspend fun unlinkVerb(request: HydrationRequest): String {
        val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
        // "permanent":true deletes for good; the provider must be able to.
        val permanent = request.bool("permanent") == true
        val sweep = sweepAuth(DeleteSweepAuthorizations.OP_UNLINK, path, request, recursive = false, discardLocal = false, permanent)
        if (sweep is DeleteSweepAuth.Refused) return reply(ok = false, error = sweep.token)
        if (sweep is DeleteSweepAuth.SpentAlready) return SpentReply().encode()
        // Declared before the delete runs, so a failed first delete stays owed.
        val sweepTotal = sweepMark(request, request.string("sweep_id"))
        nameClash(rawPath(request, "path"))?.let { return refused(sweep, "name_clash", it) }
        return when (val r = countedOffOnThrow(sweep) { hydration.unlink(path, permanent) }) {
            is UnlinkResult.Ok -> deleteOk(rawPath(request, "path"), sweepTotal, sweep)
            UnlinkResult.PathIsFolder -> refused(sweep, "path_is_folder")
            UnlinkResult.Busy -> refused(sweep, "busy")
            is UnlinkResult.Failed -> failed(sweep, r.error)
        }
    }

    private suspend fun rmdirVerb(request: HydrationRequest): String {
        val path = pluckPath(request, "path") ?: return reply(ok = false, error = "missing_path")
        // Plain rmdir is strict; "recursive":true means the whole tree.
        val recursive = request.bool("recursive") == true
        val permanent = request.bool("permanent") == true
        val sweep = sweepAuth(DeleteSweepAuthorizations.OP_RMDIR, path, request, recursive, request.bool("discard_local") == true, permanent)
        if (sweep is DeleteSweepAuth.Refused) return reply(ok = false, error = sweep.token)
        if (sweep is DeleteSweepAuth.SpentAlready) return SpentReply().encode()
        // One rmdir, recursive or not, is one item of the sweep.
        val sweepTotal = sweepMark(request, request.string("sweep_id"))
        nameClash(rawPath(request, "path"))?.let { return refused(sweep, "name_clash", it) }
        val discard = recursive && request.bool("discard_local") == true
        return when (val r = countedOffOnThrow(sweep) { if (discard) hydration.rmdirDiscardingLocal(path, permanent) else hydration.rmdir(path, recursive, permanent) }) {
            is RmdirResult.Ok -> deleteOk(rawPath(request, "path"), sweepTotal, sweep)
            RmdirResult.PathIsFile -> refused(sweep, "path_is_file")
            is RmdirResult.NotEmpty -> refused(sweep, "not_empty", notEmptyReply(r))
            RmdirResult.Busy -> refused(sweep, "busy")
            is RmdirResult.Failed -> failed(sweep, r.error)
        }
    }

    // A delete under a sweep_id counts through the sweep record (its item was spent before the delete ran, ok marks it
    // landed); otherwise a marked delete counts one item off the progress.
    private fun deleteOk(raw: String, sweepTotal: Int, sweep: DeleteSweepAuth?): String {
        spellings.forget(raw)
        val sweepItem = (sweep as? DeleteSweepAuth.Approved)?.item
        when {
            sweepItem != null -> sweeps?.confirmDelete(sweepItem)
            sweepTotal > 0 -> deleteSweep?.completed(sweepTotal)
        }
        return reply(ok = true)
    }

    // A throw, cancellation included, leaves the outcome unknown: the spent item is counted off as for Failed.
    @Suppress("TooGenericExceptionCaught") // deliberate: any throw, cancellation included, counts off and goes on
    private inline fun <T> countedOffOnThrow(sweep: DeleteSweepAuth, delete: () -> T): T =
        try {
            delete()
        } catch (e: Exception) {
            sweeps?.failed(sweep)
            throw e
        }

    // A refusal whose delete did not complete gives its sweep item back; a provider failure (Failed) keeps it spent.
    private fun refused(sweep: DeleteSweepAuth, token: String, refusal: String = reply(ok = false, error = token)): String = sweeps?.refused(sweep, token, refusal) ?: refusal

    // The item stays spent; the progress counts it off.
    private fun failed(sweep: DeleteSweepAuth, error: HydrationError): String = reply(ok = false, error = error).also { sweeps?.failed(sweep) }

    // Without a store only the destructive mark rule applies.
    private fun sweepAuth(op: String, path: String, request: HydrationRequest, recursive: Boolean, discardLocal: Boolean, permanent: Boolean): DeleteSweepAuth {
        val sweepId = request.string("sweep_id")
        val marked = (request.count("sweep_total", 0, 1..DeleteSweepProgress.SWEEP_TOTAL_MAX) ?: 0) > 0
        return sweeps?.authoriseDelete(DeleteSweepAuthorizations.DeleteFacts(op, path, recursive, discardLocal, permanent), sweepId, marked, markedDeleteNeedsSweep)
            ?: if (markedDeleteNeedsSweep && marked && sweepId == null) DeleteSweepAuth.Refused(DeleteSweepAuthorizations.SWEEP_REQUIRED) else DeleteSweepAuth.Approved(null)
    }

    // The request's sweep_total, 0 when unmarked. The ok reply completes this same total, so a late delete of an earlier
    // sweep does not count against the next. With a sweep_id the mark is ignored: the sweep record owns the progress.
    private fun sweepMark(request: HydrationRequest, sweepId: String?): Int {
        val total = request.count("sweep_total", 0, 1..DeleteSweepProgress.SWEEP_TOTAL_MAX) ?: 0
        if (total > 0 && sweepId == null) deleteSweep?.declared(total)
        return total
    }

    // The name_clash reply, when a name is spelled other than a client spelled it first.
    private fun nameClash(vararg raws: String): String? = raws.firstOrNull { spellings.clashes(it) }?.let { nfcWins.clashReply(it) }

    // The name_clash guard around a verb that records a spelling. The claim (a putIfAbsent per name that could have a
    // twin) checks and reserves in one step, so a twin-spelled verb on another connection cannot slip past a read-only
    // check. Committed when the verb succeeds, given back when it fails or is cancelled. Null: the claim clashed and the
    // verb did not run.
    // A [makesParents] verb may fail after making some folders; those stay, so their spellings are committed.
    private suspend fun <R> claimed(
        rawPath: String,
        failed: (R) -> Boolean,
        makesParents: Boolean = false,
        verb: suspend () -> R,
    ): R? {
        val claim = spellings.claim(rawPath) ?: return null
        val leaf = PathNormalizer.nfc(rawPath.trimEnd('/'))
        val absent = if (makesParents) claim.map { it.first }.filter { it != leaf && !folderRowAt(it) }.toSet() else emptySet()
        try {
            val r = verb()
            if (failed(r)) {
                val made = claim.filter { it.first in absent && folderRowAt(it.first) }
                if (made.isNotEmpty()) spellings.commit(made)
                spellings.rollback(claim - made.toSet())
            } else {
                spellings.commit(claim)
            }
            return r
        } catch (e: CancellationException) {
            spellings.rollback(claim)
            throw e
        }
    }

    private suspend fun folderRowAt(nfcPath: String): Boolean = (hydration.stat(nfcPath) as? StatResult.Ok)?.entry?.isFolder == true

    // A refused path throws [InvalidLogicalPath], which [handle] answers as invalid_path before the verb runs.
    private fun requireLogicalPath(path: String): String = if (isLogicalPath(path)) path else throw InvalidLogicalPath()

    // No stack trace: it is a refusal, answered on the wire.
    private class InvalidLogicalPath : RuntimeException(null, null, false, false)

    // Whole, or one page in path order (ListPaging).
    private suspend fun listReply(request: HydrationRequest): String {
        // Not NFC-normalised here (StateDatabase.listDirectChildren does it), but validated.
        val prefix = request.string("prefix")?.let { requireLogicalPath(it) } ?: return reply(ok = false, error = "missing_prefix")
        val paging = ListPaging.of(request, prefix)
        if (paging is ListPaging.Refused) return reply(ok = false, error = paging.token)
        val page = paging as? ListPaging.Page
        return when (val r = hydration.list(prefix, page?.window)) {
            is ListResult.Ok -> page?.reply(r) ?: serialiseListEntries(r.entries, r.complete, r.listedAtMs)
            is ListResult.Failed -> reply(ok = false, error = r.error)
        }
    }

    // view.page: one page of a read-only view for a front-end's own list (ipc-write-protocol.md section 4.2).
    private suspend fun viewPage(request: HydrationRequest): String {
        val kind = request.string("kind") ?: return reply(ok = false, error = "missing_kind")
        val offset = request.count("offset", 0, 0..Int.MAX_VALUE) ?: return reply(ok = false, error = "invalid_offset")
        val limit = request.count("limit", VIEW_PAGE_DEFAULT_LIMIT, 1..VIEW_PAGE_MAX_LIMIT)
            ?: return reply(ok = false, error = "invalid_limit")
        return when (val r = hydration.viewPage(kind, offset, limit)) {
            is ViewPageResult.Ok -> r.toWire().encode()
            ViewPageResult.UnknownView -> reply(ok = false, error = "unknown_view")
            is ViewPageResult.Failed -> reply(ok = false, error = r.error)
        }
    }

    // hydration.locate: where the items with the given remote ids are now.
    private suspend fun locateReply(request: HydrationRequest): String {
        val ids = request.strings("remote_ids") ?: return reply(ok = false, error = "missing_remote_ids")
        if (ids.size > LOCATE_MAX_IDS) return reply(ok = false, error = "too_many_ids")
        return when (val r = hydration.locate(ids)) {
            is LocateResult.Ok -> LocateReply(items = r.items.map { it.toWire() }).encode()
            is LocateResult.Failed -> reply(ok = false, error = r.error)
        }
    }
}
