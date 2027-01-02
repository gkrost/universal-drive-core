package org.krost.unidrive.onedrive

import io.socket.client.Socket
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.MdcSnapshot
import org.krost.unidrive.RemoteChangeChannelStatus
import org.krost.unidrive.http.UrlRedaction
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicLong

internal class ChangeChannelCounters {
    val hints = AtomicLong(0)
    val rotations = AtomicLong(0)

    @Volatile var lastHintAtMs: Long? = null
}

/**
 * Graph socket.io remote-change hint channel (`GET /me/drive/root/subscriptions/socketIo`).
 *
 * Subscriptions expire after 30 minutes and cannot be renewed (PATCH returns 404); the old socket goes silent at expiry
 * while staying connected, so the channel rotates [ROTATION_GRACE_MS] after `expirationDateTime`.
 * Endpoint URLs carry credentials (`token`, `applicationId`) and must never be logged unredacted.
 * All work runs on [scheduler]'s single thread. [stop] is final.
 */
internal class OneDriveChangeChannel(
    private val fetchEndpoint: suspend () -> SocketIoEndpoint,
    private val onHint: () -> Unit,
    private val counters: ChangeChannelCounters = ChangeChannelCounters(),
    private val socketFactory: ChangeSocketFactory = SocketIoChangeSocketFactory,
    private val clock: () -> Long = System::currentTimeMillis,
    private val scheduler: ChangeChannelScheduler = ThreadChangeChannelScheduler(),
) {
    private val log = LoggerFactory.getLogger(OneDriveChangeChannel::class.java)

    private val logContext = MdcSnapshot.capture()

    @Volatile private var running = false

    @Volatile private var stopped = false

    @Volatile private var state = RemoteChangeChannelStatus.State.OFF

    @Volatile private var expiresAtMs: Long? = null

    @Volatile private var socket: ChangeSocket? = null

    @Volatile private var generation = 0L
    private var endpointsFetched = 0L
    private var failures = 0
    private var connectedSinceMs: Long? = null
    private var outageWarned = false

    @Synchronized
    fun start() {
        if (running || stopped) return
        running = true
        state = RemoteChangeChannelStatus.State.CONNECTING
        scheduler.execute(logContext.wrap { openEndpoint(generation) })
    }

    @Synchronized
    fun stop() {
        if (stopped) return
        stopped = true
        running = false
        state = RemoteChangeChannelStatus.State.OFF
        expiresAtMs = null
        scheduler.shutdown()
        socket?.close()
        socket = null
    }

    fun status(): RemoteChangeChannelStatus =
        RemoteChangeChannelStatus(
            state = state,
            lastHintAtMs = counters.lastHintAtMs,
            hints = counters.hints.get(),
            expiresAtMs = if (state == RemoteChangeChannelStatus.State.OFF) null else expiresAtMs,
            rotations = counters.rotations.get(),
        )

    @Suppress("TooGenericExceptionCaught")
    private fun openEndpoint(expected: Long) {
        if (!running || expected != generation) return
        val endpoint =
            try {
                runBlocking { fetchEndpoint() }
            } catch (e: Exception) {
                if (!running) return
                onFailure("the endpoint request failed", e)
                return
            }
        if (!running || expected != generation) return
        val now = clock()
        val expiry = endpoint.expiresAtMs
        if (expiry != null && expiry <= now) {
            onFailure("the endpoint answered has already expired", null)
            return
        }
        if (endpointsFetched++ > 0) counters.rotations.incrementAndGet()
        val gen = ++generation
        var next: ChangeSocket? = null
        try {
            val created = socketFactory.create(endpoint.notificationUrl)
            next = created
            created.on(Socket.EVENT_CONNECT) { post(created) { onConnected() } }
            created.on(Socket.EVENT_DISCONNECT) { args -> post(created) { onDisconnected(args.firstOrNull()) } }
            created.on(Socket.EVENT_CONNECT_ERROR) { args -> post(created) { onFailure("connect_error", args.firstOrNull()) } }
            created.on(NOTIFICATION_EVENT) { args -> post(created) { onNotification(args.firstOrNull()) } }
            // Guarded by this lock so stop() racing with the GET cannot leave a live socket.
            synchronized(this) {
                if (!running) {
                    created.close()
                    return
                }
                socket?.close()
                socket = created
                expiresAtMs = expiry
            }
            val rotateAtMs = (expiry ?: (now + DEFAULT_LIFETIME_MS)) + ROTATION_GRACE_MS
            scheduler.schedule(rotateAtMs - now, logContext.wrap { if (running && gen == generation) rotateAtExpiry() })
            log.debug("OneDrive notifications: connecting to endpoint #{} (expires in {} s)", endpoint.tag, expiry?.let { (it - now) / 1000 })
            created.connect()
        } catch (e: Exception) {
            if (socket !== next) next?.close()
            if (running) onFailure("the socket could not connect", e)
        }
    }

    private fun rotateAtExpiry() {
        log.debug("OneDrive notifications: the endpoint expired, fetching a new one")
        state = RemoteChangeChannelStatus.State.CONNECTING
        hint()
        openEndpoint(generation)
    }

    private fun onConnected() {
        state = RemoteChangeChannelStatus.State.CONNECTED
        connectedSinceMs = clock()
        if (outageWarned) {
            log.info("OneDrive notifications connected again after {} failed attempts", failures)
        } else {
            log.debug("OneDrive notifications connected")
        }
        outageWarned = false
        hint()
    }

    private fun onDisconnected(reason: Any?) {
        onFailure("the server disconnected", reason)
    }

    private fun onNotification(payload: Any?) {
        log.debug("OneDrive notification ({} chars)", payload?.toString()?.length ?: 0)
        hint()
    }

    private fun onFailure(
        what: String,
        cause: Any?,
    ) {
        val gen = ++generation
        socket?.close()
        socket = null
        state = RemoteChangeChannelStatus.State.CONNECTING
        expiresAtMs = null
        val since = connectedSinceMs
        if (since != null && clock() - since >= STABLE_CONNECTION_MS) failures = 0
        connectedSinceMs = null
        failures++
        val delayMs = backoffMs(failures)
        if (!outageWarned) {
            outageWarned = true
            log.warn("OneDrive notifications: {} ({}); retrying in {} s, the poll covers changes meanwhile", what, describe(cause), delayMs / 1000)
        } else {
            log.debug("OneDrive notifications: {} (attempt {}, {}); retrying in {} s", what, failures, describe(cause), delayMs / 1000)
        }
        scheduler.schedule(delayMs, logContext.wrap { openEndpoint(gen) })
    }

    @Suppress("TooGenericExceptionCaught")
    private fun hint() {
        counters.hints.incrementAndGet()
        counters.lastHintAtMs = clock()
        try {
            onHint()
        } catch (e: Exception) {
            log.warn("Remote-change callback threw", e)
        }
    }

    private fun post(
        from: ChangeSocket,
        task: () -> Unit,
    ) {
        scheduler.execute(logContext.wrap { if (running && socket === from) task() })
    }

    companion object {
        internal const val NOTIFICATION_EVENT = "notification"

        internal const val ROTATION_GRACE_MS = 5_000L

        internal const val DEFAULT_LIFETIME_MS = 30L * 60_000L

        internal const val BACKOFF_INITIAL_MS = 1_000L
        internal const val BACKOFF_MAX_MS = 60_000L

        internal const val STABLE_CONNECTION_MS = 60_000L

        internal fun backoffMs(failures: Int): Long = minOf(BACKOFF_INITIAL_MS shl (failures - 1).coerceIn(0, 6), BACKOFF_MAX_MS)

        internal fun describe(cause: Any?): String {
            val text =
                when (cause) {
                    null -> "no detail"
                    is Throwable -> cause.message?.let { "${cause.javaClass.simpleName}: $it" } ?: cause.javaClass.simpleName
                    else -> cause.toString()
                }
            return UrlRedaction.redact(text).take(300)
        }
    }
}
