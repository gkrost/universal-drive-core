package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertTrue
import kotlin.test.fail
import org.krost.unidrive.testing.TestScratch

/**
 * gkrost/unidrive-cli#1028 item 10: measures what the IPC transport pool (4 platform threads) and the
 * `Dispatchers.IO` handler runs cost, so the virtual-thread change is decided on numbers, not on taste.
 *
 * A later run repeats the same method: each test prints one `#1028-measure` line with its numbers (they
 * land in the JUnit XML as system-out). The assertions pin the invariants, not the numbers:
 *  - `a_quick_request_is_answered_while_four_requests_are_open` — the 4-thread pool does not make a 5th
 *    request wait behind 4 held requests (green on main when the pool does not limit).
 *  - `a_quick_request_is_answered_while_two_hundred_requests_are_open` — the handler dispatcher does not
 *    make a request wait behind 200 held ones (red on main if `Dispatchers.IO`'s 64-thread cap queues it).
 *  - `the_transport_holds_at_most_four_platform_threads_at_idle_and_under_two_hundred_open_requests` —
 *    the transport's platform-thread footprint stays at the configured ceiling.
 */
class IpcTransportThreadCostBenchTest {
    private lateinit var socketDir: Path
    private lateinit var socketPath: Path
    private var server: IpcServer? = null

    @BeforeTest
    fun setUp() {
        socketDir = TestScratch.directory("unidrive-ipc-thread-cost-bench")
        socketPath = socketDir.resolve("bench.sock")
    }

    @AfterTest
    fun tearDown() {
        server?.close()
        Files.deleteIfExists(socketPath)
        Files.deleteIfExists(socketDir)
    }

    private fun connectClient(): SocketChannel {
        val client = SocketChannel.open(StandardProtocolFamily.UNIX)
        client.connect(UnixDomainSocketAddress.of(socketPath))
        client.configureBlocking(false)
        return client
    }

    private fun sendVerb(
        client: SocketChannel,
        verb: String,
    ) {
        val line = """{"verb":"$verb"}""" + "\n"
        val buf = ByteBuffer.wrap(line.toByteArray(Charsets.UTF_8))
        while (buf.hasRemaining()) client.write(buf)
    }

    private suspend fun readOneLine(
        client: SocketChannel,
        timeoutMs: Long,
    ): String? {
        val buf = ByteBuffer.allocate(4096)
        val sb = StringBuilder()
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            buf.clear()
            val n = client.read(buf)
            if (n > 0) {
                buf.flip()
                val bytes = ByteArray(buf.remaining()); buf.get(bytes)
                sb.append(String(bytes, Charsets.UTF_8))
                val nl = sb.indexOf('\n')
                if (nl >= 0) return sb.substring(0, nl)
            }
            delay(10)
        }
        return null
    }

    /** Platform threads of this JVM whose name starts with [prefix], as names (virtual threads are not listed by the JVM here). */
    private fun platformThreadNames(prefix: String): List<String> =
        Thread.getAllStackTraces().keys.filter { !it.isVirtual && it.name.startsWith(prefix) }.map { it.name }.sorted()

    /**
     * Waits until [count] reaches [expected] or [maxMs] pass; returns the last value seen, so a timeout reports how
     * many entered instead of measuring a smaller load as the advertised one.
     */
    private suspend fun awaitCount(
        expected: Int,
        count: () -> Int,
        maxMs: Long = 10_000,
    ): Int {
        val start = System.currentTimeMillis()
        var value = count()
        while (value < expected && System.currentTimeMillis() - start < maxMs) {
            delay(20)
            value = count()
        }
        return value
    }

    /** Starts a server with a `ping` verb and one round-trip on it, so the pool is warm before any sampling. */
    private fun startWithPing(
        scope: CoroutineScope,
        maxClients: Int = IpcServer.parseMaxClients(null),
        idleTimeoutMs: Long = IpcServer.parseIdleTimeoutMs(null),
    ): IpcServer {
        val s = IpcServer(socketPath, maxClients = maxClients, idleTimeoutMs = idleTimeoutMs)
        server = s
        s.registerHandler("ping") { _, _ -> """{"event":"pong"}""" }
        s.start(scope)
        return s
    }

    /**
     * One round-trip proves the server answers; the measurement lines carry the numbers.
     * Measures at idle, in production shape (socket watch on, idle timeout on, 32 clients).
     */
    @Test
    fun bench_transport_threads_at_idle() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            var client: SocketChannel? = null
            try {
                val s = startWithPing(scope)
                val c = connectClient().also { client = it }
                sendVerb(c, "ping")
                assertTrue(readOneLine(c, timeoutMs = 2_000)?.contains("pong") == true, "ping got no reply at idle")
                delay(500) // let the wake burst settle before sampling

                val ipcThreads = platformThreadNames("ipc-io-")
                val selectorThreads = platformThreadNames("ipc-select")
                val handlerThreads = platformThreadNames("DefaultDispatcher-worker-")
                val allPlatform = Thread.getAllStackTraces().keys.count { !it.isVirtual }
                println(
                    "#1028-measure idle: ipc-io=${ipcThreads.size} [$ipcThreads] ipc-select=${selectorThreads.size} " +
                        "dispatchers=$handlerThreads platform_total=$allPlatform",
                )

                // Shutdown cost: close() must end the executor (numbers only here; the pinned test lives in IpcDispatcherIsolationTest).
                val t0 = System.currentTimeMillis()
                s.close()
                server = null
                var remaining: List<String>
                val deadline = System.currentTimeMillis() + 6_000
                do {
                    remaining = platformThreadNames("ipc-io-")
                    if (remaining.isEmpty()) break
                    delay(50)
                } while (System.currentTimeMillis() < deadline)
                println("#1028-measure shutdown: ipc_io_threads_gone_in_ms=${System.currentTimeMillis() - t0} remaining=$remaining")
                assertTrue(remaining.isEmpty(), "ipc-io- threads survived close(): $remaining")
            } finally {
                runCatching { client?.close() }
                scope.cancel()
            }
        }

    /** The transport pool's platform threads at the ceiling while 200 connections hold a request open each. */
    @Test
    fun the_transport_holds_at_most_four_platform_threads_at_idle_and_under_two_hundred_open_requests() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val gate = CompletableDeferred<Unit>()
            val entered = AtomicInteger(0)
            val held = mutableListOf<SocketChannel>()
            try {
                val s = startWithPing(scope, maxClients = 256, idleTimeoutMs = 0)
                s.registerHandler("hold") { _, _ ->
                    entered.incrementAndGet()
                    gate.await()
                    """{"event":"held_done"}"""
                }

                // Each channel joins the list as it opens, so a failed setup still releases the ones before it.
                repeat(200) { held += connectClient() }
                for (c in held) sendVerb(c, "hold")
                val parked = awaitCount(200, { entered.get() })
                if (parked != 200) fail("only $parked of 200 handlers entered: the load was not established")

                val ipcThreads = platformThreadNames("ipc-io-")
                val handlerThreads = platformThreadNames("DefaultDispatcher-worker-")
                val allPlatform = Thread.getAllStackTraces().keys.count { !it.isVirtual }
                println(
                    "#1028-measure 200-open: entered=$parked ipc-io=${ipcThreads.size} [${ipcThreads.take(8)}...] " +
                        "dispatchers=${handlerThreads.size} platform_total=$allPlatform",
                )
                assertTrue(ipcThreads.size <= 4, "transport pool grew past 4 platform threads: ${ipcThreads.size}")

                gate.complete(Unit)
                val replies = held.map { c -> async { readOneLine(c, timeoutMs = 15_000) } }.awaitAll()
                assertTrue(replies.all { it?.contains("held_done") == true }, "held requests did not all finish: got ${replies.count { it != null }}/200")
            } finally {
                gate.complete(Unit)
                held.forEach { runCatching { it.close() } }
                scope.cancel()
            }
        }

    /** Red check candidate: with 4 held requests, a 5th quick one must not wait for the pool. */
    @Test
    fun a_quick_request_is_answered_while_four_requests_are_open() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val gate = CompletableDeferred<Unit>()
            val entered = AtomicInteger(0)
            val held = mutableListOf<SocketChannel>()
            var quick: SocketChannel? = null
            try {
                val s = startWithPing(scope, maxClients = 256, idleTimeoutMs = 0)
                s.registerHandler("hold") { _, _ ->
                    entered.incrementAndGet()
                    gate.await()
                    """{"event":"held_done"}"""
                }

                repeat(4) { held += connectClient() }
                for (c in held) sendVerb(c, "hold")
                assertTrue(awaitCount(4, { entered.get() }) == 4, "the 4 handlers did not all enter")

                val q = connectClient().also { quick = it }
                val t0 = System.currentTimeMillis()
                sendVerb(q, "ping")
                val line = readOneLine(q, timeoutMs = 1_000)
                val elapsed = System.currentTimeMillis() - t0
                if (line?.contains("pong") != true) fail("5th request got no reply within 1000 ms with 4 requests open (took ${elapsed}ms): $line")
                println("#1028-measure fifth-request-latency-ms=$elapsed")
            } finally {
                gate.complete(Unit)
                runCatching { quick?.close() }
                held.forEach { runCatching { it.close() } }
                scope.cancel()
            }
        }

    /** Red check candidate: with 200 held requests, a quick one must still be answered (the handler dispatcher must not queue it). */
    @Test
    fun a_quick_request_is_answered_while_two_hundred_requests_are_open() =
        runBlocking(Dispatchers.IO) {
            val scope = CoroutineScope(coroutineContext + SupervisorJob())
            val gate = CompletableDeferred<Unit>()
            val entered = AtomicInteger(0)
            val held = mutableListOf<SocketChannel>()
            var quick: SocketChannel? = null
            try {
                val s = startWithPing(scope, maxClients = 256, idleTimeoutMs = 0)
                s.registerHandler("hold") { _, _ ->
                    entered.incrementAndGet()
                    gate.await()
                    """{"event":"held_done"}"""
                }

                repeat(200) { held += connectClient() }
                for (c in held) sendVerb(c, "hold")
                val parked = awaitCount(200, { entered.get() })
                if (parked != 200) fail("only $parked of 200 handlers entered: the load was not established")

                val q = connectClient().also { quick = it }
                val t0 = System.currentTimeMillis()
                sendVerb(q, "ping")
                val line = readOneLine(q, timeoutMs = 1_000)
                val elapsed = System.currentTimeMillis() - t0
                if (line?.contains("pong") != true) fail("quick request got no reply within 1000 ms while $parked of 200 requests were open (took ${elapsed}ms): $line")
                println("#1028-measure quick-request-behind-200-latency-ms=$elapsed entered=$parked")
            } finally {
                gate.complete(Unit)
                runCatching { quick?.close() }
                held.forEach { runCatching { it.close() } }
                scope.cancel()
            }
        }
}
