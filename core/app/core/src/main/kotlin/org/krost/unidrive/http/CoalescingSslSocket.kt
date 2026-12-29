package org.krost.unidrive.http

import java.io.FilterOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.Socket
import java.net.SocketAddress
import java.net.SocketOption
import java.nio.channels.SocketChannel
import java.security.KeyStore
import java.util.concurrent.atomic.AtomicReference
import java.util.function.BiFunction
import javax.net.ssl.HandshakeCompletedListener
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLParameters
import javax.net.ssl.SSLSession
import javax.net.ssl.SSLSocket
import javax.net.ssl.SSLSocketFactory
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

/*
 * The size in which an upload's bytes meet the kernel.
 * Okio writes to a socket one 8 KiB segment at a time, and the JDK makes every write to a TLS socket its own record
 * and `send`: about 131,000 of each per GiB uploaded. Gathering into [SEND_COALESCE_BYTES] before the TLS layer halves
 * both. Every flush of the HTTP client still reaches the wire at once. No timeout changes: a write still blocks on a
 * full send buffer, so the upload watchdog sees a stall as before (at most [SEND_COALESCE_BYTES] later).
 */

/**
 * Application bytes per TLS 1.3 record: 2^14 less 16 of padding room and the content type byte. A TLS 1.2 record
 * holds 2^14, so a multiple of this fills records in both.
 */
internal const val TLS_RECORD_PAYLOAD_BYTES = 16_384 - 16 - 1

internal const val SEND_COALESCE_BYTES = 4 * TLS_RECORD_PAYLOAD_BYTES

/**
 * Gathers writes into whole [size]-byte blocks before [sink]; larger writes go on in whole blocks without a copy.
 * [writer] holds the calling thread while a write or flush is in flight, so a close can see a writer that a stalled
 * peer has blocked.
 */
internal class CoalescingOutputStream(
    sink: OutputStream,
    size: Int,
    private val writer: AtomicReference<Thread?>? = null,
) : FilterOutputStream(sink) {
    private val buffer = ByteArray(size)
    private var count = 0

    // The stream's monitor already serialises writes; the record lets another thread's close see one in flight.
    private inline fun writing(block: () -> Unit) {
        writer?.set(Thread.currentThread())
        try {
            block()
        } finally {
            writer?.set(null)
        }
    }

    @Synchronized
    override fun write(b: Int) = writing {
        buffer[count++] = b.toByte()
        if (count == buffer.size) drain()
    }

    @Synchronized
    override fun write(
        b: ByteArray,
        off: Int,
        len: Int,
    ) {
        java.util.Objects.checkFromIndexSize(off, len, b.size)
        writing {
            var from = off
            var left = len
            while (left > 0) {
                if (count == 0 && left >= buffer.size) {
                    val whole = left - left % buffer.size
                    out.write(b, from, whole)
                    from += whole
                    left -= whole
                    continue
                }
                val n = minOf(left, buffer.size - count)
                System.arraycopy(b, from, buffer, count, n)
                count += n
                from += n
                left -= n
                if (count == buffer.size) drain()
            }
        }
    }

    @Synchronized
    override fun flush() = writing {
        drain()
        out.flush()
    }

    // FilterOutputStream.close flushes first, so a blocked close reports itself through [writer] too.

    private fun drain() {
        if (count == 0) return
        // Emptied first: after a failed write, close must not write it again.
        val n = count
        count = 0
        out.write(buffer, 0, n)
    }
}

/** [delegate]'s TLS sockets with gathered writes; OkHttp needs [trustManager] alongside. */
internal class CoalescingSslSocketFactory(
    private val delegate: SSLSocketFactory,
    val trustManager: X509TrustManager,
) : SSLSocketFactory() {
    override fun getDefaultCipherSuites(): Array<String> = delegate.defaultCipherSuites

    override fun getSupportedCipherSuites(): Array<String> = delegate.supportedCipherSuites

    /** The layering OkHttp always uses. The wrapper keeps the plain socket, so a close can cut it under a blocked writer. */
    override fun createSocket(
        s: Socket?,
        host: String?,
        port: Int,
        autoClose: Boolean,
    ): Socket = wrap(delegate.createSocket(s, host, port, autoClose), if (autoClose) s else null)

    override fun createSocket(
        host: String?,
        port: Int,
    ): Socket = wrap(delegate.createSocket(host, port))

    override fun createSocket(
        host: String?,
        port: Int,
        localHost: InetAddress?,
        localPort: Int,
    ): Socket = wrap(delegate.createSocket(host, port, localHost, localPort))

    override fun createSocket(
        host: InetAddress?,
        port: Int,
    ): Socket = wrap(delegate.createSocket(host, port))

    override fun createSocket(
        address: InetAddress?,
        port: Int,
        localAddress: InetAddress?,
        localPort: Int,
    ): Socket = wrap(delegate.createSocket(address, port, localAddress, localPort))

    private fun wrap(
        socket: Socket,
        underlying: Socket? = null,
    ): Socket = if (socket is SSLSocket) CoalescingSslSocket(socket, underlying) else socket

    companion object {
        /**
         * The JVM's own trust (`javax.net.ssl.*`, `Windows-ROOT` on the Windows launchers) with gathered writes. One per
         * process, as OkHttp's default is, so TLS sessions are resumed across clients and the connection pool, which compares
         * factories, reuses a connection across timeout variants.
         */
        val platform: CoalescingSslSocketFactory by lazy {
            val trust =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(null as KeyStore?) }
                    .trustManagers.filterIsInstance<X509TrustManager>().single()
            val context = SSLContext.getInstance("TLS").apply { init(null, arrayOf(trust), null) }
            CoalescingSslSocketFactory(context.socketFactory, trust)
        }
    }
}

/**
 * [delegate] with its output gathered ([CoalescingOutputStream]).
 * [underlying] is the plain socket [delegate] was layered over, when owned (OkHttp's `autoClose = true`). It serves
 * [close]: the JDK's TLS close waits for the output lock, which a writer blocked in a send holds forever, so Okio's one
 * watchdog thread would block in the close and no other timeout of the process would fire.
 * [close] and [shutdownOutput] drop unflushed bytes; only a flush sends them. A caller that writes, does not flush and
 * closes loses up to [SEND_COALESCE_BYTES]; OkHttp never does that. The close does not flush on purpose: it runs on an
 * idle or abandoned connection, and a flush would wait for the lock a blocked writer holds, or for a stalled peer.
 * After a close, a write that only fills the buffer still succeeds; the next drain or flush fails.
 */
@Suppress("TooManyFunctions") // a socket has that many; each one is the delegate's
internal class CoalescingSslSocket(
    private val delegate: SSLSocket,
    private val underlying: Socket? = null,
) : SSLSocket() {
    private var output: OutputStream? = null

    // The thread whose write is in flight, or null between writes; only one write at a time (the stream's monitor).
    private val writerThread = AtomicReference<Thread?>()

    @Synchronized
    override fun getOutputStream(): OutputStream =
        output ?: CoalescingOutputStream(delegate.outputStream, SEND_COALESCE_BYTES, writerThread).also { output = it }

    override fun getInputStream(): InputStream = delegate.inputStream

    override fun getSupportedCipherSuites(): Array<String> = delegate.supportedCipherSuites

    override fun getEnabledCipherSuites(): Array<String> = delegate.enabledCipherSuites

    override fun setEnabledCipherSuites(suites: Array<String>?) {
        delegate.enabledCipherSuites = suites
    }

    override fun getSupportedProtocols(): Array<String> = delegate.supportedProtocols

    override fun getEnabledProtocols(): Array<String> = delegate.enabledProtocols

    override fun setEnabledProtocols(protocols: Array<String>?) {
        delegate.enabledProtocols = protocols
    }

    override fun getSession(): SSLSession = delegate.session

    override fun getHandshakeSession(): SSLSession? = delegate.handshakeSession

    override fun addHandshakeCompletedListener(listener: HandshakeCompletedListener?) = delegate.addHandshakeCompletedListener(listener)

    override fun removeHandshakeCompletedListener(listener: HandshakeCompletedListener?) = delegate.removeHandshakeCompletedListener(listener)

    override fun startHandshake() = delegate.startHandshake()

    override fun setUseClientMode(mode: Boolean) {
        delegate.useClientMode = mode
    }

    override fun getUseClientMode(): Boolean = delegate.useClientMode

    override fun setNeedClientAuth(need: Boolean) {
        delegate.needClientAuth = need
    }

    override fun getNeedClientAuth(): Boolean = delegate.needClientAuth

    override fun setWantClientAuth(want: Boolean) {
        delegate.wantClientAuth = want
    }

    override fun getWantClientAuth(): Boolean = delegate.wantClientAuth

    override fun setEnableSessionCreation(flag: Boolean) {
        delegate.enableSessionCreation = flag
    }

    override fun getEnableSessionCreation(): Boolean = delegate.enableSessionCreation

    override fun getSSLParameters(): SSLParameters = delegate.sslParameters

    override fun setSSLParameters(params: SSLParameters?) {
        delegate.sslParameters = params
    }

    override fun getApplicationProtocol(): String? = delegate.applicationProtocol

    override fun getHandshakeApplicationProtocol(): String? = delegate.handshakeApplicationProtocol

    override fun setHandshakeApplicationProtocolSelector(selector: BiFunction<SSLSocket, MutableList<String>, String>?) {
        delegate.handshakeApplicationProtocolSelector = selector
    }

    override fun getHandshakeApplicationProtocolSelector(): BiFunction<SSLSocket, MutableList<String>, String>? = delegate.handshakeApplicationProtocolSelector

    override fun connect(endpoint: SocketAddress?) = delegate.connect(endpoint)

    override fun connect(
        endpoint: SocketAddress?,
        timeout: Int,
    ) = delegate.connect(endpoint, timeout)

    override fun bind(bindpoint: SocketAddress?) = delegate.bind(bindpoint)

    override fun getInetAddress(): InetAddress? = delegate.inetAddress

    override fun getLocalAddress(): InetAddress? = delegate.localAddress

    override fun getPort(): Int = delegate.port

    override fun getLocalPort(): Int = delegate.localPort

    override fun getRemoteSocketAddress(): SocketAddress? = delegate.remoteSocketAddress

    override fun getLocalSocketAddress(): SocketAddress? = delegate.localSocketAddress

    override fun getChannel(): SocketChannel? = delegate.channel

    override fun setTcpNoDelay(on: Boolean) {
        delegate.tcpNoDelay = on
    }

    override fun getTcpNoDelay(): Boolean = delegate.tcpNoDelay

    override fun setSoLinger(
        on: Boolean,
        linger: Int,
    ) = delegate.setSoLinger(on, linger)

    override fun getSoLinger(): Int = delegate.soLinger

    override fun sendUrgentData(data: Int) = delegate.sendUrgentData(data)

    override fun setOOBInline(on: Boolean) {
        delegate.oobInline = on
    }

    override fun getOOBInline(): Boolean = delegate.oobInline

    override fun setSoTimeout(timeout: Int) {
        delegate.soTimeout = timeout
    }

    override fun getSoTimeout(): Int = delegate.soTimeout

    override fun setSendBufferSize(size: Int) {
        delegate.sendBufferSize = size
    }

    override fun getSendBufferSize(): Int = delegate.sendBufferSize

    override fun setReceiveBufferSize(size: Int) {
        delegate.receiveBufferSize = size
    }

    override fun getReceiveBufferSize(): Int = delegate.receiveBufferSize

    override fun setKeepAlive(on: Boolean) {
        delegate.keepAlive = on
    }

    override fun getKeepAlive(): Boolean = delegate.keepAlive

    override fun setTrafficClass(tc: Int) {
        delegate.trafficClass = tc
    }

    override fun getTrafficClass(): Int = delegate.trafficClass

    override fun setReuseAddress(on: Boolean) {
        delegate.reuseAddress = on
    }

    override fun getReuseAddress(): Boolean = delegate.reuseAddress

    /**
     * With a write in flight on another thread, cuts the plain socket first (as OkHttp's cancel does), so the blocked send
     * fails and frees the output lock. The TLS teardown write of the close then fails, and that is not rethrown. Without a
     * writer in flight this behaves as [delegate]'s close.
     */
    override fun close() {
        val writer = writerThread.get()
        val underlying = this.underlying
        // Best effort, not a reservation: a close can read a still-set record for a write that just returned, or miss one
        // about to start. Sound because every in-process close that can race a write abandons the connection (watchdog after a
        // timeout, cancel; pool eviction needs an idle one; OkHttp never overlaps writers). Do not read this as writer
        // exclusion.
        val writerInFlight =
            writer != null && writer !== Thread.currentThread() && writer.isAlive && underlying != null
        if (!writerInFlight) {
            delegate.close()
            return
        }
        try {
            underlying.close()
        } catch (_: IOException) {
            // As below: Socket.close throws IOException at most; anything else must not be swallowed.
        }
        try {
            delegate.close()
        } catch (_: IOException) {
            // The cut send broke the teardown's own write. The check above keeps a healthy close's failure rising.
        }
    }

    override fun shutdownInput() = delegate.shutdownInput()

    override fun shutdownOutput() = delegate.shutdownOutput()

    override fun toString(): String = delegate.toString()

    override fun isConnected(): Boolean = delegate.isConnected

    override fun isBound(): Boolean = delegate.isBound

    override fun isClosed(): Boolean = delegate.isClosed

    override fun isInputShutdown(): Boolean = delegate.isInputShutdown

    override fun isOutputShutdown(): Boolean = delegate.isOutputShutdown

    override fun setPerformancePreferences(
        connectionTime: Int,
        latency: Int,
        bandwidth: Int,
    ) = delegate.setPerformancePreferences(connectionTime, latency, bandwidth)

    override fun <T : Any?> setOption(
        name: SocketOption<T>?,
        value: T,
    ): Socket {
        delegate.setOption(name, value)
        return this
    }

    override fun <T : Any?> getOption(name: SocketOption<T>?): T = delegate.getOption(name)

    override fun supportedOptions(): MutableSet<SocketOption<*>> = delegate.supportedOptions()
}
