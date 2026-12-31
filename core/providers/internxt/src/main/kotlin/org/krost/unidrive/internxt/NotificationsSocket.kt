package org.krost.unidrive.internxt

import io.socket.client.IO
import io.socket.client.Socket
import org.krost.unidrive.DaemonThreadSerialScheduler
import org.slf4j.LoggerFactory
import java.net.URI

/** The slice of socket.io's [Socket] that [NotificationsClient] uses; a test seam. */
internal interface NotificationsSocket {
        /** [listener] receives the event's arguments. */
    fun on(
        event: String,
        listener: (List<Any?>) -> Unit,
    )

    fun connect()

    /** Disconnect and drop every listener. Never throws. */
    fun close()
}

internal fun interface NotificationsSocketFactory {
    fun create(
        url: String,
        token: String,
    ): NotificationsSocket
}

/** Production factory: a socket.io client configured like Internxt's own desktop app. */
internal object SocketIoNotificationsSocketFactory : NotificationsSocketFactory {
    private const val RECONNECT_INITIAL_DELAY_MS = 1_000L
    internal const val RECONNECT_MAX_DELAY_MS = 60_000L

    override fun create(
        url: String,
        token: String,
    ): NotificationsSocket {
        val options =
            IO.Options.builder()
                .setTransports(arrayOf("websocket"))
                .setAuth(mapOf("token" to token))
                .setReconnection(true)
                .setReconnectionDelay(RECONNECT_INITIAL_DELAY_MS)
                .setReconnectionDelayMax(RECONNECT_MAX_DELAY_MS)
                .setReconnectionAttempts(Integer.MAX_VALUE)
                .build()
        return SocketIoNotificationsSocket(IO.socket(URI.create(url), options))
    }
}

private class SocketIoNotificationsSocket(
    private val socket: Socket,
) : NotificationsSocket {
    private val log = LoggerFactory.getLogger(SocketIoNotificationsSocket::class.java)

    override fun on(
        event: String,
        listener: (List<Any?>) -> Unit,
    ) {
        socket.on(event) { args -> listener(args.toList()) }
    }

    override fun connect() {
        socket.connect()
    }

    override fun close() {
        try {
            socket.disconnect()
            socket.off()
        } catch (e: Exception) {
            log.debug("closing the notifications socket raised (ignored)", e)
        }
    }
}

/** Where work that must not block socket.io's event thread and delayed retries run; a test seam. */
internal interface NotificationsScheduler {
    /** Run [task] on another thread as soon as possible. */
    fun execute(task: Runnable)

    /** Run [task] on another thread after [delayMs]. */
    fun schedule(
        delayMs: Long,
        task: Runnable,
    )

    /** Cancel pending work and release the thread. Idempotent. */
    fun shutdown()
}

/** The notifications worker, on [DaemonThreadSerialScheduler]. */
internal class ThreadNotificationsScheduler : NotificationsScheduler {
    private val worker = DaemonThreadSerialScheduler("unidrive-internxt-notifications-refresh")

    override fun execute(task: Runnable) = worker.execute(task)

    override fun schedule(
        delayMs: Long,
        task: Runnable,
    ) = worker.schedule(delayMs, task)

    override fun shutdown() = worker.shutdown()
}
