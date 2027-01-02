package org.krost.unidrive.onedrive

import io.socket.client.IO
import io.socket.client.Socket
import org.krost.unidrive.DaemonThreadSerialScheduler
import org.slf4j.LoggerFactory
import java.net.URI
import java.security.MessageDigest
import java.util.HexFormat

/** Socket.io endpoint from Graph; [notificationUrl] holds credentials, so [toString] uses a short hash. */
internal class SocketIoEndpoint(
    val notificationUrl: String,
    val expiresAtMs: Long?,
) {
    /** First 8 hex digits of the URL's SHA-256 for logging. */
    val tag: String get() = shortHash(notificationUrl)

    override fun toString(): String = "SocketIoEndpoint(#$tag, expiresAtMs=$expiresAtMs)"

    companion object {
        fun shortHash(text: String): String =
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.toByteArray()), 0, 4)
    }
}

internal interface ChangeSocket {
    fun on(
        event: String,
        listener: (List<Any?>) -> Unit,
    )

    fun connect()

    /** Disconnects and drops all listeners; never throws. */
    fun close()
}

internal fun interface ChangeSocketFactory {
    fun create(url: String): ChangeSocket
}

// Websocket only (Graph does not support polling) and no library reconnect; expired sockets stay connected but silent.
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

    @Suppress("TooGenericExceptionCaught")
    override fun close() {
        try {
            socket.disconnect()
            socket.off()
        } catch (e: Exception) {
            log.debug("closing the OneDrive notifications socket raised (ignored): {}", e.javaClass.simpleName)
        }
    }
}

/** Single-thread scheduler so [OneDriveChangeChannel] state needs no lock and endpoint GETs do not block socket.io. */
internal interface ChangeChannelScheduler {
    fun execute(task: Runnable)

    fun schedule(
        delayMs: Long,
        task: Runnable,
    )

    fun shutdown()
}

internal class ThreadChangeChannelScheduler : ChangeChannelScheduler {
    private val worker = DaemonThreadSerialScheduler("unidrive-onedrive-notifications")

    override fun execute(task: Runnable) = worker.execute(task)

    override fun schedule(
        delayMs: Long,
        task: Runnable,
    ) = worker.schedule(delayMs, task)

    override fun shutdown() = worker.shutdown()
}
