package org.krost.unidrive.http

import io.ktor.client.HttpClient
import io.ktor.client.HttpClientConfig
import io.ktor.client.engine.okhttp.OkHttp
import okhttp3.Call
import okhttp3.Connection
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.Dns
import okhttp3.EventListener
import okhttp3.Protocol
import java.io.EOFException
import java.io.IOException
import java.net.BindException
import java.net.ConnectException
import java.net.NoRouteToHostException
import java.net.PortUnreachableException
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.util.Collections
import java.util.WeakHashMap
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory

/**
 * The one place that names the data plane's HTTP engine, so another engine jar on the class path changes nothing.
 * OkHttp, not CIO: CIO opens a new connection and full TLS handshake for every request that is not a plain GET/HEAD or
 * runs under `HttpTimeout`. The JDK client has no socket idle timeout, which would disable stall detection.
 * Fixed here against the defaults:
 * - HTTP/1.1 only.
 * - One pool and one dispatcher for all calls: Ktor derives a client per timeout setting, each with its own, and the
 *   default admits 5 calls per host where the retry budgets admit up to 16.
 * - Daemon dispatcher threads, so one cannot keep a one-shot CLI process alive.
 * - Idle connections are dropped after [IDLE_CONNECTION_SECONDS].
 * - TLS writes are gathered into whole records ([CoalescingSslSocketFactory]).
 * A pooled connection the server closed shows only on use (EOF "unexpected end of stream" or `newline not found:
 * limit=0`, or a reset). `retryOnConnectionFailure` stays off because it also re-sends a committed write whose answer
 * was lost. Instead:
 * - A non-GET/HEAD on an HTTP/1.1 connection idle for [PROBE_AFTER_IDLE_NANOS] or more is preceded by a 1 ms read
 *   probe. A closed connection is dropped with all idle ones and a fresh one used; nothing was written, so this is safe
 *   for a PUT. 10 s is what OkHttp waits; at 50 ms the probe ran, and timed out, before nearly every request of a
 *   burst. Reads are not probed (on Windows the 1 ms read waits 2 to 16 ms for a timer tick). Idle time runs from
 *   `connectionReleased`, not from the response headers.
 * - A GET/HEAD failing before its answer on EOF or reset (not timeout, refused connect or cancellation) is sent once
 *   more, on another connection. Idle ones are dropped only if that one had been idle that long: every dropped TLS
 *   connection costs a handshake.
 * - Nothing else is retried: a lost answer to a written body surfaces to the providers' ladders.
 */
public fun unidriveHttpClient(
    tls: ClientTls? = null,
    staleProbeAfterIdleMs: Long? = null,
    configure: HttpClientConfig<*>.() -> Unit,
): HttpClient =
    buildUnidriveHttpClient(
        tls,
        probeAfterIdleNanos = staleProbeAfterIdleMs?.times(1_000_000L) ?: PROBE_AFTER_IDLE_NANOS,
        configure = configure,
    )

/** Test seams: name lookup, probe count, idle time before a probe, plain sockets and whether TLS writes are gathered. */
internal fun buildUnidriveHttpClient(
    tls: ClientTls? = null,
    lookup: Dns? = null,
    onProbe: (() -> Unit)? = null,
    probeAfterIdleNanos: Long = PROBE_AFTER_IDLE_NANOS,
    rawSockets: SocketFactory = SocketFactory.getDefault(),
    gatherTlsWrites: Boolean = true,
    configure: HttpClientConfig<*>.() -> Unit,
): HttpClient {
    // Built once: the pool reuses a connection only for an equal factory.
    val tlsSockets =
        when {
            !gatherTlsWrites -> null
            tls != null -> CoalescingSslSocketFactory(tls.socketFactory, tls.trustManager)
            else -> CoalescingSslSocketFactory.platform
        }
    val pool = ConnectionPool(MAX_IDLE_CONNECTIONS, IDLE_CONNECTION_SECONDS, TimeUnit.SECONDS)
    val lastUse = Collections.synchronizedMap(WeakHashMap<Connection, Long>())
    // Calls that failed on a connection idle for a probe's wait or longer.
    val failedAfterIdle = Collections.synchronizedMap(WeakHashMap<Call, Unit>())
    val dispatcher =
        Dispatcher(
            ThreadPoolExecutor(0, Int.MAX_VALUE, DISPATCHER_THREAD_KEEP_ALIVE_SECONDS, TimeUnit.SECONDS, SynchronousQueue()) { runnable ->
                Thread(runnable, "unidrive-http").apply { isDaemon = true }
            },
        ).apply {
            maxRequests = MAX_CALLS
            maxRequestsPerHost = MAX_CALLS
        }
    return HttpClient(OkHttp) {
        configure()
        engine {
            config {
                // The default silently re-sends a committed write, which can duplicate a create or turn a successful conditional
                // write into a conflict. The providers' ladders own every retry.
                retryOnConnectionFailure(false)
                if (lookup != null) dns(lookup)
                // Idle time starts when the call releases the connection (for a download, the end of its body).
                eventListener(
                    object : EventListener() {
                        override fun connectionReleased(
                            call: Call,
                            connection: Connection,
                        ) {
                            lastUse[connection] = System.nanoTime()
                        }
                    },
                )
                // The stale-connection recovery above; outermost so it sees what the others raise.
                addInterceptor { chain ->
                    val request = chain.request()
                    try {
                        chain.proceed(request)
                    } catch (e: IOException) {
                        val afterIdle = failedAfterIdle.remove(chain.call()) != null
                        if (!e.canBeSentAgain(request.method, chain.call().isCanceled())) throw e
                        // Other idle connections go only when this one had idled a probe's wait: a server closes idle ones together, one
                        // reset in a burst says nothing about the rest.
                        if (afterIdle) pool.evictAll()
                        chain.proceed(request)
                    }
                }
                // OkHttp's default gzip would decode content stored encoded, so a staged download would write wrong bytes and lose
                // the length check.
                addInterceptor { chain ->
                    val request = chain.request()
                    if (request.header("Accept-Encoding") == null) {
                        chain.proceed(request.newBuilder().header("Accept-Encoding", "identity").build())
                    } else {
                        chain.proceed(request)
                    }
                }
                addNetworkInterceptor { chain ->
                    val connection = chain.connection()
                    val lastUseNanos = connection?.let { lastUse[it] }
                    if (connection != null && chain.request().method !in READ_METHODS) {
                        if (connection.probeFindsItClosed(lastUseNanos, onProbe = onProbe, probeAfterIdleNanos = probeAfterIdleNanos)) {
                            pool.evictAll()
                            runCatching { connection.socket().close() }
                            throw StaleConnectionException()
                        }
                    }
                    val sentAfterIdle = lastUseNanos != null && System.nanoTime() - lastUseNanos >= probeAfterIdleNanos
                    onFailure({ if (sentAfterIdle) failedAfterIdle[chain.call()] = Unit }) { chain.proceed(chain.request()) }
                }
                protocols(listOf(Protocol.HTTP_1_1))
                connectionPool(pool)
                dispatcher(dispatcher)
                socketFactory(rawSockets)
                when {
                    tlsSockets != null -> sslSocketFactory(tlsSockets, tlsSockets.trustManager)
                    tls != null -> sslSocketFactory(tls.socketFactory, tls.trustManager)
                }
                if (tls != null) hostnameVerifier { _, _ -> true }
            }
        }
    }
}

private inline fun <T> onFailure(
    note: () -> Unit,
    send: () -> T,
): T =
    try {
        send()
    } catch (e: IOException) {
        note()
        throw e
    }

// Raised before a byte of the request was written.
private class StaleConnectionException : IOException("the server had closed the pooled connection before the request was sent")

private val READ_METHODS = setOf("GET", "HEAD")

// Only an uncancelled call that wrote nothing, or a read that failed on a connection-level error.
private fun IOException.canBeSentAgain(
    method: String,
    cancelled: Boolean,
): Boolean = !cancelled && (this is StaleConnectionException || (method in READ_METHODS && looksLikeDeadConnection()))

// A server-closed connection shows as EOF or reset.
private fun IOException.looksLikeDeadConnection(): Boolean =
    generateSequence<Throwable>(this) { it.cause }.take(6).any { t ->
        t is EOFException ||
            (
                t is SocketException &&
                    t !is ConnectException &&
                    t !is NoRouteToHostException &&
                    t !is BindException &&
                    t !is PortUnreachableException
            )
    } && generateSequence<Throwable>(this) { it.cause }.take(6).none { it is SocketTimeoutException }

// The probe OkHttp itself makes: a 1 ms read; end of stream or an error means closed.
private fun Socket.isClosedByPeer(): Boolean {
    val before = soTimeout
    return try {
        soTimeout = 1
        getInputStream().read() // -1: the peer closed. A byte: data on an idle HTTP/1.1 connection is as unusable as an EOF
        true
    } catch (_: SocketTimeoutException) {
        false
    } catch (_: IOException) {
        true
    } finally {
        runCatching { soTimeout = before }
    }
}

/**
 * Only HTTP/1.1 is probed: an HTTP/2 connection's reader thread blocks in the very read the probe would make, so the
 * probe hangs, and its reader sees a close or GOAWAY anyway.
 */
internal fun Connection.probeFindsItClosed(
    lastUseNanos: Long?,
    nowNanos: Long = System.nanoTime(),
    onProbe: (() -> Unit)? = null,
    probeAfterIdleNanos: Long = PROBE_AFTER_IDLE_NANOS,
): Boolean {
    if (protocol() != Protocol.HTTP_1_1 || lastUseNanos == null) return false
    if (nowNanos - lastUseNanos < probeAfterIdleNanos) return false
    onProbe?.invoke()
    return socket().isClosedByPeer()
}

internal const val PROBE_AFTER_IDLE_NANOS = 10_000_000_000L
private const val MAX_IDLE_CONNECTIONS = 16

/**
 * Longer than one poll interval (60 s plus up to 10 % jitter), so an idle daemon opens no TLS connection per poll, and
 * below the 90 s after which Front Door is reported (Microsoft Q&A, not product docs) to close an idle one. Keep-alive
 * limits are mostly undocumented: Cloudflare (Internxt) documents 400 s; an AWS re:Post question reports S3 closing
 * after 3 to 5 s, so S3 lowers the probe to 2 s (`staleProbeAfterIdleMs`).
 */
internal const val IDLE_CONNECTION_SECONDS = 75L
private const val MAX_CALLS = 64

// Twice the idle limit: at a 60 s poll a thread died just before the next poll needed it.
internal const val DISPATCHER_THREAD_KEEP_ALIVE_SECONDS = 150L
