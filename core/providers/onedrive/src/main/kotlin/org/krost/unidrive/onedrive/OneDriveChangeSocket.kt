package org.krost.unidrive.onedrive

import io.socket.client.IO
import io.socket.client.Socket
import org.krost.unidrive.DaemonThreadSerialScheduler
import org.slf4j.LoggerFactory
import java.net.URI
import java.security.MessageDigest
import java.util.HexFormat

/**
 * The drive's socket.io endpoint as `GET /me/drive/root/subscriptions/socketIo` answers it. [notificationUrl] carries
 * `token` and `applicationId` in its query: it is a credential. [toString] shows a short hash of it, never the URL.
 */
internal class SocketIoEndpoint(
    val notificationUrl: String,
    /** Epoch ms of the subscription's `expirationDateTime`, null when the reply has none that parses. */
    val expiresAtMs: Long?,
) {
    /** A short, stable tag of the URL for the log: the first 8 hex digits of its SHA-256. */
    val tag: String get() = shortHash(notificationUrl)

    override fun toString(): String = "SocketIoEndpoint(#$tag, expiresAtMs=$expiresAtMs)"

    companion object {
        fun shortHash(text: String): String =
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toByteArray()), 0, 4)
    }
}

/**
 * The slice of socket.io's [Socket] that [OneDriveChangeChannel] uses. A seam so the rotation and back-off are
 * testable without a network (a fake socket the test drives by hand).
 */
internal interface ChangeSocket {
    /** Register [listener] for [event]; it receives the event's arguments. */
    fun on(
        event: String,
        listener: (List<Any?>) -> Unit,
    )

    fun connect()

    /** Disconnect and drop every listener. Never throws. */
    fun close()
}

internal fun interface ChangeSocketFactory {
    /** A socket for [url], exactly as Graph returned it. */
    fun create(url: String): ChangeSocket
}

/**
 * Production factory: websocket only (Graph does not support polling), a new manager per endpoint, and the library's
 * reconnect off. A socket of an expired subscription stays "connected" but silent, and socket.io does not reconnect one the
 * server closed, so [OneDriveChangeChannel] fetches a fresh endpoint every time.
 */
internal object SocketIoChangeSocketFactory : ChangeSocketFactory {
    override fun create(url: String): ChangeSocket {
        val options =
            IO.Options.builder()
                .setTransports(arrayOf("websocket"))
                .setForceNew(true)
                .setReconnection(false)
                .build()
        return SocketIoChangeSocket(IO.socket(URI.create(url), options))
    }
}

private class SocketIoChangeSocket(
    private val socket: Socket,
) : ChangeSocket {
    private val log = LoggerFactory.getLogger(SocketIoChangeSocket::class.java)

    override fun on(
        event: String,
        listener: (List<Any?>) -> Unit,
    ) {
        socket.on(event) { args -> listener(args.toList()) }
    }

    override fun connect() {
        socket.connect()
    }

    @Suppress("TooGenericExceptionCaught") // close() never throws: a failure here only means the socket is gone already
    override fun close() {
        try {
            socket.disconnect()
            socket.off()
        } catch (e: Exception) {
            log.debug("closing the OneDrive notifications socket raised (ignored): {}", e.javaClass.simpleName)
        }
    }
}

/**
 * Where [OneDriveChangeChannel] runs its work (the endpoint GET must not block socket.io's event thread) and its timers.
 * One thread, so the channel's state needs no lock. Tests drive time by hand through it.
 */

internal interface ChangeChannelScheduler {
    /** Run [task] on the channel's thread as soon as possible. */
    fun execute(task: Runnable)

    /** Run [task] on the channel's thread after [delayMs]. */
    fun schedule(
        delayMs: Long,
        task: Runnable,
    )

    /** Drop pending work and release the thread. Idempotent. */
    fun shutdown()
}

/** One daemon thread, so a channel that is left open cannot keep the JVM alive. */
internal class ThreadChangeChannelScheduler : ChangeChannelScheduler {
    private val worker = DaemonThreadSerialScheduler("unidrive-onedrive-notifications")

    override fun execute(task: Runnable) = worker.execute(task)

    override fun schedule(
        delayMs: Long,
        task: Runnable,
    ) = worker.schedule(delayMs, task)

    override fun shutdown() = worker.shutdown()
}
