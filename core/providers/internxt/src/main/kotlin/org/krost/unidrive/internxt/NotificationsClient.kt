package org.krost.unidrive.internxt

import io.socket.client.Socket
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.MdcSnapshot
import org.krost.unidrive.RemoteChangeChannelStatus
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * The socket.io connection to Internxt's change feed. A frame is only a wake signal for [onRemoteChange]. Frames are
 * not filtered by `clientId`: every installation sends the same product name, so it cannot prove a mutation was ours.
 * socket.io reconnects with capped exponential backoff; each (re)connect fires one hint for what was missed. The
 * periodic poll is the safety net throughout.
 *
 * ## Which `connect_error` is an auth problem
 *
 * Only one that looks like a rejected token (401/403 on the upgrade, somewhere in the cause chain, or an
 * authentication message in the namespace payload) forces a token refresh and one rebuild. Transport errors must not:
 * a rebuild restarts socket.io's backoff from 1 s, which made an unreachable endpoint a rebuild every ~10 s for ever.
 *
 * Forced refreshes are rate limited: one per window, 60 s doubling to 15 min while a refresh fails or does not cure
 * the rejection, reset by a connect. A failed refresh keeps the old socket; a destroyed one (namespace rejection) is
 * retried on a timer, as it never reports again.
 *
 * ## Which `connect_error` is permanent
 *
 * A failed TLS identity (seen: a certificate for another domain) or an upgrade answered with 2xx, 3xx, 404 or 410
 * stops the client for the process. Offline, timeout, refused and 5xx keep the backoff.
 *
 * ## Backing off an unreachable endpoint
 *
 * socket.io alone retries every <= 60 s for ever. After [PARK_AFTER_ATTEMPTS] failures in a row the socket is closed
 * and probed with a new one after [REFRESH_MIN_INTERVAL_MS], doubling to [REFRESH_MAX_INTERVAL_MS]; a connect resets
 * it. Auth rejections are never parked.
 *
 * ## Logging
 *
 * One WARN per outage, DEBUG after it, one INFO on recovery; a failed refresh logs the HTTP status only at WARN.
 */
internal class NotificationsClient(
    private val notificationsUrl: String,
    private val tokenSupplier: suspend (forceRefresh: Boolean) -> String,
    private val onRemoteChange: () -> Unit,
    private val socketFactory: NotificationsSocketFactory = SocketIoNotificationsSocketFactory,
    private val clock: () -> Long = System::currentTimeMillis,
    private val scheduler: NotificationsScheduler = ThreadNotificationsScheduler(),
) {
    private val log = LoggerFactory.getLogger(NotificationsClient::class.java)

        // The MDC of the daemon that built the client: socket.io's one event thread and the scheduler's thread run their
        // work in it, so the lines name the daemon in a log two daemons share.
    private val logContext = MdcSnapshot.capture()
    private val running = AtomicBoolean(false)
    private val socketRef = AtomicReference<NotificationsSocket?>(null)

        // The reading for daemon.status `notifications`.
    @Volatile private var socketConnected = false

        // Outage and refresh state, guarded by [lock]: listeners run on socket.io's thread, refreshes on [scheduler]'s.
    private val lock = Any()
    private var failedAttempts = 0
    private var outageStartedMs = 0L
    private var outageWarned = false
    private var refreshFailureWarned = false
    private var refreshInProgress = false
    private var refreshedSinceConnect = false
    private var retryScheduled = false
    private var refreshIntervalMs = REFRESH_MIN_INTERVAL_MS
    private var nextRefreshAtMs = 0L
    private var parkDelayMs = REFRESH_MIN_INTERVAL_MS
    @Volatile private var currentToken = ""

        /**
     * Connects with [token], which must be fresh enough for the handshake. Idempotent. A failure is logged once and
     * socket.io keeps reconnecting.
     */
    fun connect(token: String) {
        if (!running.compareAndSet(false, true)) {
            log.debug("connect() called while already running; ignoring")
            return
        }
        socketConnected = false
        try {
            currentToken = token
            val socket = buildSocket(token)
            socketRef.set(socket)
            socket.connect()
        } catch (e: Exception) {
            running.set(false)
                        // The socket is a latency win and polling the safety net: a connect failure must not crash the daemon.
            log.warn("Internxt notifications WS connect failed; falling back to poll-only sync", e)
        }
    }

        /**
     * Idempotent. MUST be called from the provider's `close()` / `logout()`: socket.io owns a non-daemon thread that
     * keeps the JVM alive.
     */
    fun disconnect() {
        if (!running.compareAndSet(true, false)) return
        scheduler.shutdown()
                // Under [lock], which a rebuild re-checks under: else one that passed its `running` check could store and connect
                // a fresh socket after this close, with no later disconnect to stop its reconnect loop.
        synchronized(lock) { socketRef.getAndSet(null)?.close() }
    }

        /** `daemon.status` `notifications`: off when stopped, else connected or (backing off, parked, probing) connecting. */
    internal fun channelStatus(): RemoteChangeChannelStatus =
        when {
            !running.get() -> RemoteChangeChannelStatus(RemoteChangeChannelStatus.State.OFF)
            socketConnected -> RemoteChangeChannelStatus(RemoteChangeChannelStatus.State.CONNECTED)
            else -> RemoteChangeChannelStatus(RemoteChangeChannelStatus.State.CONNECTING)
        }

    private fun buildSocket(token: String): NotificationsSocket {
        val socket = socketFactory.create(notificationsUrl, token)

        fun on(
            event: String,
            listener: (List<Any?>) -> Unit,
        ) = socket.on(event) { args -> logContext.around { listener(args) } }

        on(Socket.EVENT_CONNECT) { onConnected(socket) }

        on(Socket.EVENT_DISCONNECT) { args ->
                        // A dropped channel must not read connected until socket.io's next event.
            socketConnected = false
            log.debug("Internxt notifications WS disconnected: {}", args.firstOrNull())
        }

        on(Socket.EVENT_CONNECT_ERROR) { args -> onConnectError(socket, args.firstOrNull()) }

        on("event") { args ->
            val raw = args.firstOrNull()
            handleIncomingFrame(raw)
        }
        return socket
    }

    private fun onConnected(socket: NotificationsSocket) {
        if (socketRef.get() !== socket) return // superseded by a rebuild
        socketConnected = true
        val recovery =
            synchronized(lock) {
                val summary =
                    if (failedAttempts > 0) {
                        "recovered after $failedAttempts failed attempts over ${(clock() - outageStartedMs) / 1000} s"
                    } else {
                        null
                    }
                failedAttempts = 0
                outageWarned = false
                refreshFailureWarned = false
                refreshedSinceConnect = false
                refreshIntervalMs = REFRESH_MIN_INTERVAL_MS
                nextRefreshAtMs = 0L
                parkDelayMs = REFRESH_MIN_INTERVAL_MS
                summary
            }
                // Events of the disconnected window are gone, so every (re)connect fires one wake hint.
        if (recovery != null) {
            log.info("Internxt notifications WS connected ({})", recovery)
        } else {
            log.info("Internxt notifications WS connected")
        }
        safeInvokeCallback()
    }

    private fun onConnectError(
        socket: NotificationsSocket,
        error: Any?,
    ) {
        if (!running.get() || socketRef.get() !== socket) return // disconnected, or superseded by a rebuild
        socketConnected = false
        val description = describe(error)
        var attempt = 0
        var firstOfOutage = false
        synchronized(lock) {
            if (failedAttempts == 0) outageStartedMs = clock()
            attempt = ++failedAttempts
            firstOfOutage = !outageWarned
            outageWarned = true
        }
        val permanent = if (looksLikeAuthRejection(error)) null else permanentFailure(error)
        if (permanent != null) {
            log.warn(
                "Internxt notifications endpoint {} is not usable ({}); notifications are off for this process " +
                    "and sync polls only. Restart the process to try again. {}",
                notificationsUrl,
                permanent,
                description,
            )
            disconnect()
            return
        }
        if (firstOfOutage) {
            log.warn(
                "Internxt notifications unreachable, polling only; reconnecting in the background with backoff up to {} min: {}",
                REFRESH_MAX_INTERVAL_MS / 60_000,
                description,
            )
        } else {
            log.debug("Internxt notifications WS connect_error (attempt {}): {}", attempt, description)
        }
        if (looksLikeAuthRejection(error)) {
                        // A namespace-level rejection is a payload; socket.io destroys the socket on it and never retries.
            requestRefresh(socket, socketIsDead = error !is Throwable)
        } else if (attempt >= PARK_AFTER_ATTEMPTS) {
            park(socket)
        }
    }

        // Stops socket.io's retry loop and probes later with a new socket.
    private fun park(socket: NotificationsSocket) {
        val waitMs =
            synchronized(lock) {
                parkDelayMs.also { parkDelayMs = minOf(it * 2, REFRESH_MAX_INTERVAL_MS) }
            }
        log.debug("Internxt notifications WS parked for {} s", waitMs / 1000)
        socket.close()
        scheduler.schedule(waitMs, logContext.wrap { probe(socket) })
    }

    private fun probe(parked: NotificationsSocket) {
        if (!running.get() || socketRef.get() !== parked) return
        try {
            val probing = buildSocket(currentToken)
            synchronized(lock) {
                if (!running.get() || socketRef.get() !== parked) {
                    probing.close()
                    return
                }
                                // Stored before connect(): onConnected checks the reference.
                socketRef.set(probing)
                try {
                    probing.connect()
                } catch (e: Exception) {
                    socketRef.set(parked)
                    probing.close()
                    throw e
                }
            }
        } catch (e: Exception) {
            log.warn("Internxt notifications WS probe failed to start ({}); probing again in 15 min", e.javaClass.simpleName)
            if (running.get() && socketRef.get() === parked) {
                scheduler.schedule(REFRESH_MAX_INTERVAL_MS, logContext.wrap { probe(parked) })
            }
        }
    }

    internal fun handleIncomingFrame(raw: Any?) {
        log.debug("Internxt notification (clientId={})", extractClientId(raw))
        safeInvokeCallback()
    }

    private fun safeInvokeCallback() {
        try {
            onRemoteChange()
        } catch (e: Exception) {
                        // An engine callback must not kill socket.io's thread.
            log.warn("Remote-change callback threw", e)
        }
    }

        // A forced token refresh, unless one is running or the rate limit says it is too early (coalesces the bursts).
    private fun requestRefresh(
        socket: NotificationsSocket,
        socketIsDead: Boolean,
    ) {
        var allowed = false
        var waitMs = 0L
        synchronized(lock) {
            val now = clock()
            when {
                refreshInProgress -> {}
                now < nextRefreshAtMs -> {
                    waitMs = nextRefreshAtMs - now
                    if (socketIsDead) scheduleRetryLocked(socket)
                }
                else -> {
                                        // The last refresh worked and the server rejected again: asking more often will not help.
                    if (refreshedSinceConnect) {
                        refreshIntervalMs = minOf(refreshIntervalMs * 2, REFRESH_MAX_INTERVAL_MS)
                    }
                    refreshInProgress = true
                    nextRefreshAtMs = now + refreshIntervalMs
                    allowed = true
                }
            }
        }
        if (!allowed) {
            log.debug("Internxt notifications auth rejection; forced token refresh not due for {} s", waitMs / 1000)
            return
        }
                // The token supplier suspends and does HTTP, so it leaves socket.io's thread for the scheduler's.
        scheduler.execute(logContext.wrap { refreshAndRebuild(socket, socketIsDead) })
    }

        // Retries once the window opens: a destroyed socket stays silent. Caller holds [lock].
    private fun scheduleRetryLocked(socket: NotificationsSocket) {
        if (retryScheduled) return
        retryScheduled = true
        scheduler.schedule(
            (nextRefreshAtMs - clock()).coerceAtLeast(0L),
            logContext.wrap {
                synchronized(lock) { retryScheduled = false }
                if (running.get() && socketRef.get() === socket) requestRefresh(socket, socketIsDead = true)
            },
        )
    }

    private fun refreshAndRebuild(
        stale: NotificationsSocket,
        socketIsDead: Boolean,
    ) {
        try {
            if (!running.get()) return
            val freshToken = runBlocking { tokenSupplier(true) }
            if (!running.get() || socketRef.get() !== stale) return // disconnected or superseded meanwhile
            val rebuilt = buildSocket(freshToken)
            currentToken = freshToken
                        // Store and connect are one step under [lock], so they cannot interleave with disconnect()'s swap-and-close.
            synchronized(lock) {
                if (!running.get() || socketRef.get() !== stale) {
                    rebuilt.close()
                    return
                }
                socketRef.set(rebuilt)
                rebuilt.connect()
            }
            stale.close()
            synchronized(lock) { refreshedSinceConnect = true }
            log.info("Internxt notifications WS rebuilt with a refreshed token after an authentication rejection")
        } catch (e: Exception) {
            if (!running.get()) {
                                // disconnect() interrupted; no WARN.
                log.debug("Internxt notifications refresh abandoned by disconnect()", e)
                return
            }
            var intervalMs = 0L
            var firstFailure = false
            synchronized(lock) {
                refreshIntervalMs = minOf(refreshIntervalMs * 2, REFRESH_MAX_INTERVAL_MS)
                intervalMs = refreshIntervalMs
                nextRefreshAtMs = clock() + refreshIntervalMs
                refreshedSinceConnect = false
                firstFailure = !refreshFailureWarned
                refreshFailureWarned = true
                if (socketIsDead) scheduleRetryLocked(stale)
            }
                        // The old socket is kept (a destroyed one is retried by the timer). Status only at WARN.
            if (firstFailure) {
                log.warn(
                    "Internxt notifications token refresh failed ({}); next attempt in {} s, polling only meanwhile",
                    statusOnly(e),
                    intervalMs / 1000,
                )
            }
            log.debug("Internxt notifications token refresh failure detail", e)
        } finally {
            synchronized(lock) { refreshInProgress = false }
        }
    }

    companion object {
                /** First wait between forced refreshes, restored by a connect. */
        internal const val REFRESH_MIN_INTERVAL_MS = 60_000L

                /** Ceiling of that wait. */
        internal const val REFRESH_MAX_INTERVAL_MS = 15L * 60_000L

                /** Failures in a row after which parked probes replace socket.io's retry loop. */
        internal const val PARK_AFTER_ATTEMPTS = 5

                // OkHttp says "Expected HTTP 101 response but was '401 Unauthorized'", a socket.io middleware {"message": "..."}.
                // The 401/403 must not be part of a host:port, an address or a longer number.
        private val AUTH_REJECTION =
            Regex(
                "(?i)(?<![\\d.:/-])(401|403)(?!\\d|[.:]\\d)" +
                    "|unauthori[sz]ed|forbidden|authentication (error|failed)" +
                    "|invalid[ _-]?(token|jwt)|(token|jwt)\\W+(is\\W+)?(expired|invalid)|expired\\W+(token|jwt)",
            )

        private val HTTP_STATUS = Regex("\\(HTTP \\d{3}\\)")

        private const val MAX_CAUSE_DEPTH = 8

                /** Looks through a [Throwable]'s cause chain (the status sits below the EngineIOException) or the payload text. */
        internal fun looksLikeAuthRejection(error: Any?): Boolean {
            if (error == null) return false
            if (error !is Throwable) return AUTH_REJECTION.containsMatchIn(error.toString())
            var t: Throwable? = error
            var depth = 0
            while (t != null && depth < MAX_CAUSE_DEPTH) {
                if (t.message?.let { AUTH_REJECTION.containsMatchIn(it) } == true) return true
                t = t.cause?.takeIf { it !== t }
                depth++
            }
            return false
        }

                // As OkHttp words a refused upgrade.
        private val UPGRADE_STATUS = Regex("Expected HTTP 101 response but was '(\\d{3})")

                /** Why the endpoint can never be the notifications server, or null. Auth rejections never reach this. */
        internal fun permanentFailure(error: Any?): String? {
            if (error !is Throwable) return null
            var t: Throwable? = error
            var depth = 0
            while (t != null && depth < MAX_CAUSE_DEPTH) {
                when {
                    t is javax.net.ssl.SSLPeerUnverifiedException ->
                        return "TLS: the server's certificate is not valid for this host name"
                    t is java.security.cert.CertificateException || t is java.security.cert.CertPathValidatorException ||
                        t.javaClass.name == "sun.security.validator.ValidatorException" ->
                        return "TLS: the server's certificate is not trusted"
                }
                val status = t.message?.let { UPGRADE_STATUS.find(it) }?.groupValues?.get(1)?.toInt()
                if (status != null && (status in 200..399 || status == 404 || status == 410)) {
                    return "the websocket upgrade was answered with HTTP $status"
                }
                t = t.cause?.takeIf { it !== t }
                depth++
            }
            return null
        }

                /** The exception chain in one line, so "websocket error" comes with its cause. */
        internal fun describe(error: Any?): String {
            if (error !is Throwable) return error?.toString().orEmpty().take(300)
            val parts = mutableListOf<String>()
            var t: Throwable? = error
            while (t != null && parts.size < 4) {
                val name = t.javaClass.simpleName
                parts += t.message?.let { "$name: $it" } ?: name
                t = t.cause?.takeIf { it !== t }
            }
            return parts.joinToString(" <- ").take(400)
        }

                // Exception class and only the HTTP status part of the message, never the body.
        private fun statusOnly(e: Throwable): String {
            val message = e.message.orEmpty()
            val status = HTTP_STATUS.find(message)
            val text = if (status != null) message.substring(0, status.range.last + 1) else message.take(120)
            return "${e.javaClass.simpleName}: $text"
        }

                /** The frame's `clientId`. Takes `Any?` so tests can pass a `Map` instead of org.json. */
        internal fun extractClientId(raw: Any?): String? {
            if (raw == null) return null
            if (raw is org.json.JSONObject) {
                return if (raw.has("clientId") && !raw.isNull("clientId")) {
                    raw.optString("clientId").takeIf { it.isNotEmpty() }
                } else {
                    null
                }
            }
            if (raw is Map<*, *>) {
                val v = raw["clientId"] ?: return null
                return v.toString().takeIf { it.isNotEmpty() }
            }
            return null
        }
    }
}
