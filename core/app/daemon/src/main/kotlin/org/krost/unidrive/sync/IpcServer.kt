package org.krost.unidrive.sync

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.http.UrlRedaction
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.Os
import org.krost.unidrive.io.OwnerOnly
import org.krost.unidrive.io.ndjsonLine
import org.krost.unidrive.io.ndjsonString
import org.krost.unidrive.ipc.ErrorReply
import org.krost.unidrive.ipc.HandlerThrewReply
import org.krost.unidrive.ipc.IpcErrorTokens
import org.krost.unidrive.ipc.OkReply
import org.krost.unidrive.nameAndStatus
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.ServerSocketChannel
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.CopyOnWriteArrayList

class IpcServer(
    private val socketPath: Path,
    private val transportDispatcher: kotlinx.coroutines.CoroutineDispatcher? = null,
    private val handlerDispatcher: kotlinx.coroutines.CoroutineDispatcher = Dispatchers.IO,
    writeTimeoutMs: Long = readWriteTimeoutFromEnv(),
    // See docs/dev/specs/ipc-authentication.md; null (no handshake) is for bare unit tests only.
    private val auth: IpcAuth? = null,
    val maxClients: Int = readMaxClientsFromEnv(),
    // 0 disables the idle timeout.
    private val idleTimeoutMs: Long = readIdleTimeoutFromEnv(),
    private val clock: () -> Long = MONOTONIC_MS,
    private val refusalLingerMs: Long = REFUSAL_LINGER_MS,
) {
    internal var transportShutdownWaitMs: Long = TRANSPORT_SHUTDOWN_WAIT_MS

    // 0 disables the watcher.
    internal var socketWatchIntervalMs: Long = SOCKET_WATCH_INTERVAL_MS
    internal val socketProbeSuccesses: Int get() = socketWatcher?.probeSuccesses ?: 0
    internal val socketChecks: Int get() = socketWatcher?.checks ?: 0

    // 0 probes on every watcher round.
    internal var socketProbeIntervalMs: Long = SOCKET_PROBE_INTERVAL_MS

    internal var peerWatchAfterMs: Long = IpcReadSelector.DEFAULT_PEER_WATCH_AFTER_MS

    internal val peerWatchesStarted: Int get() = peerWatch?.started?.get() ?: 0

    internal val armedChannels: Int get() = readSelector?.armedChannels ?: 0

    internal fun idleWaitMs(): Long? = readSelector?.nearestDeadlineMs()

    internal var socketFileIdentity: (Path) -> Any? = IpcSocketWatcher::fileIdentity

    private val writeTimeoutNs: Long = writeTimeoutMs * 1_000_000L

    data class SyncState(
        val profile: String,
        val phase: String? = null,
        val scanCount: Int = 0,
        val actionTotal: Int = 0,
        val actionIndex: Int = 0,
        val lastAction: String? = null,
        val lastPath: String? = null,
        val isComplete: Boolean = false,
        val downloaded: Int = 0,
        val uploaded: Int = 0,
        val conflicts: Int = 0,
        val durationMs: Long = 0,
    )

    val syncState: SyncState?
        get() = syncStream.state

    /** Eventually-consistent count of connected clients; monotonic per client until it closes. */
    val clientCount: Int
        get() = clients.size

    private val log = LoggerFactory.getLogger(IpcServer::class.java)
    private data class ClientEntry(
        val channel: SocketChannel,
        val id: String,
        val writeMutex: Mutex = Mutex(),
    ) {
        @Volatile
        var lastRequestAtMs: Long = 0L

        @Volatile
        var idleExempt: Boolean = false
    }
    private val clients = CopyOnWriteArrayList<ClientEntry>()
    private val syncStream = IpcSyncStream()
    private val handlers = java.util.concurrent.ConcurrentHashMap<String, suspend (String, String) -> String>()

    // Counts only requests that reach a registered handler (bounded key set).
    private val servedByVerb = java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.LongAdder>()
    private val closeListeners = CopyOnWriteArrayList<(String) -> Unit>()
    private var serverChannel: ServerSocketChannel? = null

    @Volatile
    private var readSelector: IpcReadSelector? = null

    @Volatile
    private var peerWatch: IpcPeerWatch? = null

    // Set once start() binds the socket so close() only removes files this server owns.
    @Volatile
    private var ownsSocketFiles = false
    private var acceptJob: Job? = null
    private var broadcastJob: Job? = null

    private var socketWatchJob: Job? = null
    private var socketWatcher: IpcSocketWatcher? = null

    internal val socketRebinds: Int
        get() = socketWatcher?.rebinds ?: 0
    private val rebindLock = Any()

    @Volatile
    private var closing = false
    private var ownedTransport: java.util.concurrent.ExecutorService? = null

    private val syncSubscribers = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

    private val lingeringRefusals = java.util.concurrent.atomic.AtomicInteger(0)

    // One-shot slot per connection (requests run sequentially per reader).
    private val pendingPostReply = java.util.concurrent.ConcurrentHashMap<String, suspend () -> Unit>()

    private val authSessions = java.util.concurrent.ConcurrentHashMap<String, IpcAuth.Session>()

    /** Registers a one-shot handler for [verb]; throws if already registered. */
    fun registerHandler(verb: String, handler: suspend (connectionId: String, json: String) -> String) {
        require(handlers.putIfAbsent(verb, handler) == null) {
            "Handler for verb '$verb' is already registered"
        }
    }

    /** Optional reply for unregistered verbs after auth; null answers `unknown_verb`. */
    @Volatile var unregisteredVerbReply: (verb: String) -> String? = { null }

    fun registerConnectionCloseListener(listener: (connectionId: String) -> Unit) {
        closeListeners.add(listener)
    }

    private val idleExemptVerbs = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
    private val idleHolds = CopyOnWriteArrayList<(String) -> Boolean>()

    fun registerIdleHold(holds: (connectionId: String) -> Boolean) {
        idleHolds.add(holds)
    }

    /** Exempts a connection from idle closing once a handler accepts one of [verbs]. */
    fun registerIdleExemptVerbs(verbs: Collection<String>) {
        idleExemptVerbs.addAll(verbs)
    }

    private val cancelOnPeerGoneVerbs = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

    /** Cancels in-flight requests for [verbs] (reads safe to abort mid-flight) if the peer disconnects. */
    fun registerCancelOnPeerGoneVerbs(verbs: Collection<String>) {
        cancelOnPeerGoneVerbs.addAll(verbs)
    }

    internal val droppedBroadcastEventsForTest: Long
        get() = syncStream.refused.get()

    // Public for `IpcProgressReporter` tests in `:app:sync`.
    fun <T> underSyncStreamLockForTest(block: () -> T): T = syncStream.underLock(block)

    fun setStateForTest(state: SyncState) {
        underSyncStreamLockForTest { syncStream.state = state }
    }

    /** Emits [json] on `sync.subscribe`, applying [state] atomically under the stream lock. */
    fun emit(
        json: String,
        state: ((SyncState?) -> SyncState)? = null,
    ) {
        if (!syncStream.emit(json, state)) {
            log.warn("sync-progress broadcast event dropped (channel full, cap=256) — the fan-out loop did not keep up")
        }
    }

    /** Writes [json] (newline appended) to one connection; returns false and cleans up on failure. */
    suspend fun writeToConnection(connectionId: String, json: String): Boolean {
        val entry = clients.firstOrNull { it.id == connectionId } ?: return false
        val bytes = (ndjsonLine(json) + "\n").toByteArray(Charsets.UTF_8)
        return try {
            entry.writeMutex.withLock {
                writeNonBlocking(entry.channel, ByteBuffer.wrap(bytes))
            }
            true
        } catch (e: IOException) {
            log.debug("IPC: writeToConnection failed for id={}: {}", entry.id, e.message)
            closeChannel(entry.channel) // first: out of the count means no arm left
            clients.remove(entry)
            closeListeners.forEach { it(entry.id) }
            false
        }
    }

    /** Closes one connection from the server side; unknown IDs are ignored. */
    fun closeConnection(connectionId: String) {
        clients.firstOrNull { it.id == connectionId }?.let { closeChannel(it.channel) }
    }

    /** Marks a connection as a `sync.subscribe` subscriber until disconnected. */
    fun registerSyncSubscriber(connectionId: String) {
        syncSubscribers.add(connectionId)
        syncStream.subscribeNow(connectionId)
    }

    /** Removes a connection from the sync subscriber set (idempotent). */
    fun unregisterSyncSubscriber(connectionId: String) {
        syncSubscribers.remove(connectionId)
        syncStream.remove(connectionId)
    }

    /**
     * Schedules a one-shot action to run after the current request's reply is written.
     * Must be called inside a verb handler; discarded if the handler throws.
     */
    fun scheduleAfterReply(connectionId: String, action: suspend () -> Unit) {
        pendingPostReply[connectionId] = action
    }

    val authEnabled: Boolean
        get() = auth != null

    /**
     * Granted handshake scope (`full` or `read`), or null if unauthenticated, closed, or no [IpcAuth].
     * When [authEnabled] is true, treat null as `read`.
     */
    fun scopeOf(connectionId: String): String? = authSessions[connectionId]?.scope?.wire

    fun clientOf(connectionId: String): String? = authSessions[connectionId]?.client

    /** Requests dispatched per verb since server creation, sorted by verb. */
    fun requestCounts(): Map<String, Long> = servedByVerb.entries.associateTo(sortedMapOf()) { it.key to it.value.sum() }

    // Public for `IpcProgressReporter` tests in `:app:sync`.
    val syncSubscribersSnapshot: Set<String>
        get() = syncSubscribers.toSet()

    internal fun clientsForTest(): List<String> =
        clients.map { e ->
            val scope = authSessions[e.id]?.let { it.scope?.wire ?: "handshake" } ?: "no-session"
            "${e.id} scope=$scope open=${e.channel.isOpen} since_last_request_ms=${clock() - e.lastRequestAtMs}"
        }

    /** Registers `sync.subscribe` (see docs/dev/specs/sync-progress-events.md). */
    fun registerSyncSubscribeVerb() {
        registerHandler("sync.subscribe") { connId, _ ->
            scheduleAfterReply(connId) {
                syncStream.subscribe(connId) { flushStateDumpTo(connId, it) }
                syncSubscribers.add(connId)
            }
            OkReply().encode()
        }
        registerConnectionCloseListener { connId -> unregisterSyncSubscriber(connId) }
    }

    fun start(scope: CoroutineScope) {
        reclaimStaleSocket()

        val server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)
        server.bind(UnixDomainSocketAddress.of(socketPath))
        ownsSocketFiles = true
        // Defense-in-depth on top of the owner-only folder; non-fatal if the FS refuses.
        val restricted = OwnerOnly.restrictFile(socketPath)
        // Local infrastructure path, intentionally unhashed.
        if (!restricted.restricted) log.warn("IPC: could not restrict the permissions of {}: {}", socketPath, restricted)
        serverChannel = server

        val selector = IpcReadSelector(peerWatchAfterMs)
        readSelector = selector.also { peerWatch = IpcPeerWatch(it, MAX_REQUEST_BYTES) { id -> closeListeners.forEach { l -> l(id) } } }

        val transport: kotlinx.coroutines.CoroutineDispatcher = transportDispatcher ?: newTransportDispatcher()
        log.info(
            "IPC: transport pool size={} write_timeout_ms={} idle_timeout_ms={} max_clients={}",
            TRANSPORT_POOL_SIZE,
            writeTimeoutNs / 1_000_000L,
            idleTimeoutMs,
            maxClients,
        )

        val probe = IpcSocketProbe(socketPath)
        fun launchAcceptLoop(listener: ServerSocketChannel): Job =
            scope.launch(transport) {
                while (isActive) {
                    try {
                        val sc = listener.accept()
                        if (probe.accept(sc) || !admit(sc, scope, transport)) continue
                        sc.configureBlocking(false)
                        val connId = java.util.UUID.randomUUID().toString()
                        val entry = ClientEntry(sc, connId).also { it.lastRequestAtMs = clock() }
                        auth?.let { authSessions[connId] = it.newSession() }
                        clients.add(entry)
                        log.debug("IPC: client connected id={} (total={})", connId, clients.size)
                        scope.launch(transport) {
                            val buf = ByteBuffer.allocate(MAX_REQUEST_BYTES)
                            // Buffer raw bytes so a multi-byte UTF-8 character split across reads decodes intact.
                            val pending = java.io.ByteArrayOutputStream()
                            val readAhead = java.io.ByteArrayOutputStream()
                            try {
                                while (isActive) {
                                    if (authSessions[connId]?.timedOut() == true) {
                                        log.debug("IPC: closing unauthenticated client id={} after the handshake timeout", connId)
                                        break
                                    }
                                    buf.clear()
                                    val n = sc.read(buf)
                                    if (n < 0) break  // client closed
                                    if (n == 0) {
                                        if (idleExpired(entry)) {
                                            log.info("IPC: closing idle connection id={} (no request for {} ms)", connId, idleTimeoutMs)
                                            break
                                        }
                                        selector.awaitReadable(sc, recheckDelayMs(connId, entry), armsPeerWatch = true)
                                        continue
                                    }
                                    buf.flip()
                                    val bytes = ByteArray(buf.remaining()).also { buf.get(it) }
                                    pending.write(bytes)
                                    // Enforce MAX_REQUEST_BYTES per line (not per read) so pipelined lines split across reads both succeed.
                                    var data = pending.toByteArray()
                                    var start = 0
                                    var tooLarge = false
                                    var idx = data.indexOfNewline(start)
                                    while (idx >= 0) {
                                        if (idx - start > MAX_REQUEST_BYTES) {
                                            log.warn("IPC: request too large ({} bytes), closing client", idx - start)
                                            tooLarge = true
                                            break
                                        }
                                        val line = String(data, start, idx - start, Charsets.UTF_8)
                                        start = idx + 1
                                        dispatchRequest(sc, connId, line, readAhead)
                                        if (!sc.isOpen) break // closed by the request (failed handshakes)
                                        entry.lastRequestAtMs = clock()
                                        if (readAhead.size() > 0) {
                                            data = data.copyOfRange(start, data.size) + readAhead.toByteArray()
                                            readAhead.reset()
                                            start = 0
                                        }
                                        idx = data.indexOfNewline(start)
                                    }
                                    if (!tooLarge && sc.isOpen && data.size - start > MAX_REQUEST_BYTES) {
                                        log.warn("IPC: request too large ({} bytes without a newline), closing client", data.size - start)
                                        tooLarge = true
                                    }
                                    if (tooLarge) {
                                        runCatching { sc.close() }
                                        break
                                    }
                                    pending.reset()
                                    pending.write(data, start, data.size - start)
                                }
                            } catch (e: IOException) {
                                log.debug("IPC: client reader closed: {}", e.message)
                            } finally {
                                runCatching { sc.close() }.also { selector.forget(sc) } // first: out of the count means no arm left
                                clients.remove(entry)
                                authSessions.remove(connId)
                                log.debug("IPC: reader exited, client removed id={} (total={})", connId, clients.size)
                                closeListeners.forEach { it(connId) }
                            }
                        }
                    } catch (_: java.nio.channels.AsynchronousCloseException) {
                        break
                    } catch (e: IOException) {
                        if (isActive) log.warn("IPC: accept error", e)
                    }
                }
            }
        acceptJob = launchAcceptLoop(server)
        val watcher = IpcSocketWatcher(socketPath, socketWatchIntervalMs, { closing }, socketFileIdentity, probe, socketProbeIntervalMs) { installListener(it) { next -> launchAcceptLoop(next) } }
        socketWatcher = watcher
        if (socketWatchIntervalMs > 0) socketWatchJob = scope.launch(transport) { watcher.run() }

        broadcastJob = syncStream.start(CoroutineScope(scope.coroutineContext + transport), ::writeToConnection)
    }

    fun close() {
        closing = true
        socketWatchJob?.cancel()
        syncStream.close()
        // Exclude watcher rebinds so no new listener is installed after this block.
        synchronized(rebindLock) {
            acceptJob?.cancel()
            broadcastJob?.cancel()
            runCatching { serverChannel?.close() }
        }
        for (entry in clients) {
            runCatching { entry.channel.close() }
            closeListeners.forEach { it(entry.id) }
        }
        clients.clear()
        readSelector?.close()
        readSelector = null
        syncSubscribers.clear()
        syncStream.clear()
        pendingPostReply.clear()
        authSessions.clear()
        // Only remove files bound by this server; clearing prevents a second close() from deleting a successor's socket.
        if (ownsSocketFiles) {
            ownsSocketFiles = false
            IpcSocketFiles.deleteSocketFiles(socketPath)
        }
        ownedTransport?.let { es ->
            es.shutdown()
            val finished =
                try {
                    es.awaitTermination(transportShutdownWaitMs, java.util.concurrent.TimeUnit.MILLISECONDS)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    false
                }
            if (!finished) {
                log.warn("IPC: transport tasks still running {} ms after close; interrupting them", transportShutdownWaitMs)
                es.shutdownNow()
            }
            ownedTransport = null
        }
    }

    // Swaps in a rebound listener unless close() ran first.
    private fun installListener(
        next: ServerSocketChannel,
        startAcceptLoop: (ServerSocketChannel) -> Job,
    ): Boolean =
        synchronized(rebindLock) {
            if (closing) return@synchronized false
            val old = serverChannel
            acceptJob?.cancel()
            serverChannel = next
            acceptJob = startAcceptLoop(next)
            runCatching { old?.close() }
            true
        }

    private fun newTransportDispatcher(): kotlinx.coroutines.CoroutineDispatcher {
        val es = java.util.concurrent.Executors.newFixedThreadPool(TRANSPORT_POOL_SIZE, ipcIoThreadFactory())
        ownedTransport = es
        return es.asCoroutineDispatcher()
    }

    // Other IOExceptions propagate: never delete a socket we can't classify.
    private fun reclaimStaleSocket() {
        when (IpcStaleSocket.removeIfStale(socketPath)) {
            IpcStaleSocket.Outcome.LIVE -> error("Another daemon is already listening on $socketPath")
            IpcStaleSocket.Outcome.CHANGED -> error("The socket file $socketPath was replaced while it was checked")
            IpcStaleSocket.Outcome.UNKNOWN -> error("Could not determine whether the socket file $socketPath is stale")
            else -> Unit
        }
    }

    /**
     * Replays [state] as initial state-dump events to one subscriber after `sync.subscribe`.
     * No-op when [state] is null; stops on partial write and relies on dead-client cleanup.
     */
    suspend fun flushStateDumpTo(
        connectionId: String,
        state: SyncState? = syncState,
    ) {
        if (state == null) return
        val entry = clients.firstOrNull { it.id == connectionId } ?: run {
            log.warn(
                "IPC: flushStateDumpTo called for unknown connection id={}; " +
                    "client likely closed between sync.subscribe parse and post-reply hook",
                connectionId,
            )
            return
        }
        val lines = IpcSyncStream.dumpLines(state, java.time.Instant.now().toString())
        for (line in lines) {
            val bytes = (line + "\n").toByteArray(Charsets.UTF_8)
            try {
                entry.writeMutex.withLock {
                    writeNonBlocking(entry.channel, ByteBuffer.wrap(bytes))
                }
            } catch (e: IOException) {
                log.debug("IPC: failed to flush state dump to subscriber: {}", e.message)
                closeChannel(entry.channel) // first: out of the count means no arm left
                clients.remove(entry)
                syncSubscribers.remove(connectionId)
                return
            }
        }
    }

    // Read-scope connections omit exception messages because they can hold local paths or provider errors.
    private fun handlerThrewReply(
        connId: String,
        verb: String,
        e: Exception,
    ): String {
        val full = auth == null || authSessions[connId]?.scope == IpcAuth.Scope.FULL
        return HandlerThrewReply(verb = verb, message = if (full) UrlRedaction.redact(e.message ?: "") else null).encode()
    }

    private suspend fun dispatchRequest(
        client: SocketChannel,
        connId: String,
        line: String,
        readAhead: java.io.ByteArrayOutputStream = java.io.ByteArrayOutputStream(),
    ) {
        pendingPostReply.remove(connId)

        // Every well-framed request line gets a reply so clients never hang on silence.
        val verb = parseVerb(line)
        val session = authSessions[connId]
        val fresh = session?.scope == null
        val gate =
            auth?.gate(session, verb, line)?.let {
                if (fresh && IpcClientSlots.overReadLimit(session?.scope, authSessions.values, maxClients)) IpcClientSlots.READ_REFUSAL else it
            }
        val handler = verb?.let { handlers[it] }
        if (gate == null && handler != null && verb in idleExemptVerbs) clients.firstOrNull { it.channel === client }?.idleExempt = true
        // Counted before running so daemon.status includes itself.
        if (gate == null && handler != null) servedByVerb.computeIfAbsent(verb) { java.util.concurrent.atomic.LongAdder() }.increment()
        var handlerThrew = false
        val reply = when {
            gate != null -> gate.json
            verb == null -> {
                log.warn("IPC: request without a usable 'verb' (missing, not a string, repeated, or not one JSON object): {}", requestShape(line))
                ErrorReply(error = IpcErrorTokens.MissingVerb.token).encode()
            }
            handler == null -> unregisteredVerbReply(verb) ?: run {
                log.warn("IPC: no handler for verb {}", jsonString(verb.take(80)))
                ErrorReply(error = IpcErrorTokens.UnknownVerb.token).encode()
            }
            else -> try {
                val run: suspend () -> String = { kotlinx.coroutines.withContext(handlerDispatcher + org.krost.unidrive.http.Priority.Foreground) { handler(connId, line) } }
                peerWatch?.around(client, connId, readAhead, verb in cancelOnPeerGoneVerbs, run) ?: run()
            } catch (_: IpcPeerGoneException) {
                log.debug("IPC: request '{}' of id={} cancelled, its client went away", verb, connId)
                closeChannel(client)
                return
            } catch (e: Exception) {
                currentCoroutineContext().ensureActive()
                handlerThrew = true
                LogPath.error(log, "IPC: handler '$verb' threw ({})\n{}", e.nameAndStatus(), LogPath.frames(e), LogPath.atDebug(e))
                handlerThrewReply(connId, verb, e)
            }
        }
        val entry = clients.firstOrNull { it.channel === client } ?: return
        if (gate?.close == true) {
            // Release admission before the requester observes the refusal and reconnects.
            clients.remove(entry)
            authSessions.remove(connId)
        }
        runCatching {
            entry.writeMutex.withLock {
                writeNonBlocking(entry.channel, ByteBuffer.wrap((ndjsonLine(reply) + "\n").toByteArray(Charsets.UTF_8)))
            }
        }.onFailure { e ->
            // Close on reply write failure so the client fails fast instead of waiting for its timeout.
            LogPath.warn(
                log,
                "IPC: reply write failed for id={}, closing the connection: {}: {}",
                connId,
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
            closeChannel(entry.channel)
        }
        if (gate?.close == true) {
            runCatching { client.close() }
        }
        val pending = pendingPostReply.remove(connId)
        if (!handlerThrew && pending != null) {
            runCatching {
                kotlinx.coroutines.withContext(handlerDispatcher) { pending() }
            }.onFailure { e ->
                currentCoroutineContext().ensureActive()
                LogPath.warn(log, "IPC: post-reply hook for connId={} threw: {}: {}", connId, e.nameAndStatus(), LogPath.atDebug(e.message))
            }
        }
    }

    // Time spent waiting for a reply does not count toward idleTimeoutMs.
    private fun idleExpired(entry: ClientEntry): Boolean =
        idleTimeoutMs > 0 &&
            clock() - entry.lastRequestAtMs >= idleTimeoutMs &&
            !permanentlyIdleExempt(entry) && idleHolds.none { it(entry.id) }

    private fun permanentlyIdleExempt(entry: ClientEntry): Boolean =
        entry.id in syncSubscribers || (entry.idleExempt && scopeOf(entry.id) != IpcAuth.Scope.READ.wire)

    private fun admit(
        sc: SocketChannel,
        scope: CoroutineScope,
        transport: CoroutineDispatcher,
    ): Boolean =
        when (val a = IpcClientSlots.admission(clients.map { it.id }, { id -> authSessions[id]?.let { it.scope == null } == true }, maxClients)) {
            IpcClientSlots.Admission.Admit -> true
            IpcClientSlots.Admission.Refuse -> false.also {
                log.warn("IPC: max clients ({}) reached, refusing connection", maxClients)
                refuse(sc, scope, transport)
            }
            is IpcClientSlots.Admission.EvictThenAdmit -> true.also {
                log.info("IPC: {} connections wait for their handshake; closing the oldest id={}", IpcClientSlots.MAX_PENDING_HANDSHAKES, a.oldest)
                clients.firstOrNull { it.id == a.oldest }?.let { closeChannel(it.channel); clients.remove(it) }
            }
        }

    // Closing a channel does not interrupt the selector; call before removing the client so its arm is released.
    private fun closeChannel(sc: SocketChannel) {
        runCatching { sc.close() }
        readSelector?.forget(sc)
    }

    private fun recheckDelayMs(
        connId: String,
        entry: ClientEntry,
    ): Long? =
        IpcIdleRecheck.delayMs(
            authSessions[connId]?.handshakeRemainingMs(),
            IpcIdleRecheck.idleDelayMs(
                idleTimeoutMs,
                clock() - entry.lastRequestAtMs,
                permanentlyIdleExempt(entry),
                { idleHolds.any { it(entry.id) } },
                clock !== MONOTONIC_MS,
            ),
        )

    // Shut down write side and drain read side asynchronously so closing with unread input
    // does not RST the connection before the client reads too_many_clients (especially on Windows).
    private fun refuse(
        sc: SocketChannel,
        scope: CoroutineScope,
        transport: CoroutineDispatcher,
    ) {
        try {
            sc.configureBlocking(false)
            val line = ByteBuffer.wrap((IpcClientSlots.TOO_MANY_CLIENTS + "\n").toByteArray(Charsets.UTF_8))
            writeWhileWritable(sc, line, System.nanoTime() + REFUSAL_WRITE_TIMEOUT_NS)
            sc.shutdownOutput()
        } catch (_: Exception) {
            runCatching { sc.close() }
            return
        }
        if (lingeringRefusals.incrementAndGet() <= MAX_LINGERING_REFUSALS) {
            try {
                val job = scope.launch(transport) { IpcRefusalDrain.untilEofOrDeadline(sc, refusalLingerMs, MAX_REQUEST_BYTES) }
                // Runs on every end of the job, including a cancellation before it started (server stop).
                job.invokeOnCompletion {
                    lingeringRefusals.decrementAndGet()
                    runCatching { sc.close() }
                }
                return
            } catch (_: Exception) {
                // Could not schedule: fall through to the immediate close.
            }
        }
        lingeringRefusals.decrementAndGet()
        runCatching { IpcRefusalDrain.available(sc, MAX_REQUEST_BYTES) }
        runCatching { sc.close() }
    }

    private suspend fun writeNonBlocking(
        client: SocketChannel,
        buf: ByteBuffer,
    ) = writeAllNonBlocking(client, buf, writeTimeoutNs)

    companion object {
        // UNIDRIVE_IPC_MAX_CLIENTS (docs/env-vars.md): clamped to 4..256; invalid or <= 0 uses default.
        const val DEFAULT_MAX_CLIENTS = 32
        private const val MIN_MAX_CLIENTS = 4
        private const val MAX_MAX_CLIENTS = 256

        fun parseMaxClients(raw: String?): Int {
            val n = raw?.trim()?.toIntOrNull() ?: return DEFAULT_MAX_CLIENTS
            return if (n <= 0) DEFAULT_MAX_CLIENTS else n.coerceIn(MIN_MAX_CLIENTS, MAX_MAX_CLIENTS)
        }

        internal fun readMaxClientsFromEnv(): Int = parseMaxClients(System.getenv("UNIDRIVE_IPC_MAX_CLIENTS"))

        private const val REFUSAL_WRITE_TIMEOUT_NS = 200_000_000L

        internal const val REFUSAL_LINGER_MS = 200L
        private const val MAX_LINGERING_REFUSALS = 64

        // UNIDRIVE_IPC_IDLE_TIMEOUT_MS (docs/env-vars.md): 0 = off, else clamped to 1 min..24 h.
        internal const val DEFAULT_IDLE_TIMEOUT_MS = 30 * 60 * 1000L
        private const val MIN_IDLE_TIMEOUT_MS = 60 * 1000L
        private const val MAX_IDLE_TIMEOUT_MS = 24 * 60 * 60 * 1000L

        internal fun parseIdleTimeoutMs(raw: String?): Long {
            val ms = raw?.trim()?.toLongOrNull() ?: return DEFAULT_IDLE_TIMEOUT_MS
            return when {
                ms == 0L -> 0L
                ms < 0L -> DEFAULT_IDLE_TIMEOUT_MS
                else -> ms.coerceIn(MIN_IDLE_TIMEOUT_MS, MAX_IDLE_TIMEOUT_MS)
            }
        }

        internal fun readIdleTimeoutFromEnv(): Long = parseIdleTimeoutMs(System.getenv("UNIDRIVE_IPC_IDLE_TIMEOUT_MS"))

        const val SOCKET_WATCH_INTERVAL_MS = 5_000L
        const val MAX_REQUEST_BYTES = 64 * 1024
        private const val TRANSPORT_POOL_SIZE = 4
        internal const val TRANSPORT_SHUTDOWN_WAIT_MS = 5_000L

        private val MONOTONIC_MS: () -> Long = { System.nanoTime() / 1_000_000L }

        const val SOCKET_PROBE_INTERVAL_MS = 30_000L

        /** Quotes [s] as a single JSON string literal. */
        fun jsonString(s: String): String = ndjsonString(s)

        // Bounded before kotlinx parses because its tree reader recurses per array level.
        private const val MAX_REQUEST_DEPTH = 64

        // Rejects duplicate `verb` keys because kotlinx keeps the last while the hydration parser keeps the first.
        internal fun parseVerb(line: String): String? {
            if (countTopLevelMembers(line, "verb") != 1) return null
            val request =
                try {
                    Json.parseToJsonElement(line)
                } catch (_: Exception) {
                    return null
                }
            val verb = (request as? JsonObject)?.get("verb") as? JsonPrimitive ?: return null
            return if (verb.isString) verb.content else null
        }

        // Never log the raw line: authenticated requests (e.g. auth.login) can carry passwords.
        internal fun requestShape(line: String): String =
            runCatching { (Json.parseToJsonElement(line) as? JsonObject)?.keys?.joinToString(", ") { jsonString(it) } }
                .getOrNull()
                ?.let { "length ${line.length}, members: ${it.take(200)}" }
                ?: "length ${line.length}, not one JSON object"

        // Returns -1 when nesting exceeds MAX_REQUEST_DEPTH or a string is unterminated.
        private fun countTopLevelMembers(line: String, name: String): Int {
            var count = 0
            var depth = 0
            var atName = false
            var i = 0
            while (i < line.length) {
                when (val c = line[i]) {
                    '{', '[' -> {
                        if (++depth > MAX_REQUEST_DEPTH) return -1
                        atName = c == '{' && depth == 1
                    }
                    '}', ']' -> depth--
                    ',' -> atName = depth == 1
                    '"' -> {
                        val end = closingQuote(line, i)
                        if (end < 0) return -1
                        if (atName && stringIs(line, i, end, name)) count++
                        atName = false
                        i = end
                    }
                }
                i++
            }
            return count
        }

        private fun closingQuote(line: String, open: Int): Int {
            var i = open + 1
            while (i < line.length) {
                when (line[i]) {
                    '\\' -> i += 2
                    '"' -> return i
                    else -> i++
                }
            }
            return -1
        }

        private fun stringIs(line: String, open: Int, close: Int, text: String): Boolean {
            if ((open + 1 until close).none { line[it] == '\\' }) {
                return close - open - 1 == text.length && line.regionMatches(open + 1, text, 0, text.length)
            }
            val decoded = runCatching { Json.parseToJsonElement(line.substring(open, close + 1)).jsonPrimitive.content }
            return decoded.getOrNull() == text
        }

        internal fun parseWriteTimeoutMs(raw: String?): Long {
            if (raw == null) return 5_000L
            return raw.toLongOrNull()?.takeIf { it in 100L..600_000L } ?: 5_000L
        }

        internal fun readWriteTimeoutFromEnv(): Long =
            parseWriteTimeoutMs(System.getenv("UNIDRIVE_IPC_WRITE_TIMEOUT_MS"))

        private fun ipcIoThreadFactory(): java.util.concurrent.ThreadFactory {
            val counter = java.util.concurrent.atomic.AtomicInteger(0)
            return java.util.concurrent.ThreadFactory { r ->
                Thread(r, "ipc-io-${counter.incrementAndGet()}").apply {
                    isDaemon = true
                }
            }
        }

        fun socketBaseName(profileName: String): String = IpcSocketPaths.socketBaseName(profileName)

        fun canonicalDiskName(profileName: String): String = IpcSocketPaths.canonicalDiskName(profileName)

        internal fun canonicalDiskName(profileName: String, socketDirectory: Path): String =
            IpcSocketPaths.canonicalDiskName(profileName, socketDirectory)

        fun removeStaleSocketFiles(socketPath: Path) = IpcSocketFiles.removeStaleSocketFiles(socketPath)

        fun defaultSocketPath(profileName: String): Path = IpcSocketPaths.defaultSocketPath(profileName)

        internal fun defaultSocketPath(
            profileName: String,
            tmpDir: Path,
            windows: Boolean,
            override: Path? = IpcSocketDir.overrideDirectory(),
        ): Path = IpcSocketPaths.defaultSocketPath(profileName, tmpDir, windows, override)

        internal fun defaultSocketDirectory(): Path = IpcSocketPaths.defaultSocketDirectory()

        internal fun diskNameDirectory(): Path = IpcSocketPaths.diskNameDirectory()
    }
}
