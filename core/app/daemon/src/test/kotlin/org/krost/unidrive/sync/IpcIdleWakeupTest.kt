package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assume.assumeTrue
import org.krost.unidrive.testing.TestScratch
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1081: an idle IPC connection costs nothing between events (its reader sleeps until the idle time is
 * up, not for one second at a time), a request that ends at once starts no peer watch, and the watch of a request that runs
 * on still sees its client go away. These run on the real clock: the server's own default, not a manual one.
 */
class IpcIdleWakeupTest {
    private lateinit var socketDir: Path
    private lateinit var socketPath: Path
    private var server: IpcServer? = null
    private val serverScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val clients = mutableListOf<SocketChannel>()

    @BeforeTest
    fun setUp() {
        socketDir = TestScratch.directory("unidrive-ipc-idle-wakeup")
        socketPath = socketDir.resolve("idle.sock")
    }

    @AfterTest
    fun tearDown() {
        clients.forEach { runCatching { it.close() } }
        serverScope.cancel()
        server?.close()
        socketDir.toFile().deleteRecursively()
    }

    private fun newServer(idleTimeoutMs: Long = 0): IpcServer =
        IpcServer(socketPath, maxClients = 8, idleTimeoutMs = idleTimeoutMs).also {
            server = it
            it.registerHandler("ping") { _, _ -> """{"ok":true}""" }
        }

    private fun connect(): SocketChannel =
        SocketChannel.open(StandardProtocolFamily.UNIX).also {
            it.connect(UnixDomainSocketAddress.of(socketPath))
            clients += it
        }

    private fun send(
        client: SocketChannel,
        request: String,
    ) {
        val buf = ByteBuffer.wrap((request + "\n").toByteArray(Charsets.UTF_8))
        while (buf.hasRemaining()) client.write(buf)
    }

    private fun readLine(client: SocketChannel): String? {
        val out = java.io.ByteArrayOutputStream()
        val one = ByteBuffer.allocate(1)
        while (true) {
            one.clear()
            if (client.read(one) < 0) return null
            if (one.get(0) == '\n'.code.toByte()) return out.toString(Charsets.UTF_8)
            out.write(one.get(0).toInt())
        }
    }

    private fun roundTrip(
        client: SocketChannel,
        request: String,
    ): String? = send(client, request).let { readLine(client) }

    private suspend fun waitUntil(
        what: String,
        condition: () -> Boolean,
    ) {
        val deadline = System.currentTimeMillis() + 10_000
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out waiting until $what" }
            delay(5)
        }
    }

    // ── the idle wait ───────────────────────────────────────────────────────

    @Test
    fun `an idle connection is not woken between events`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer(idleTimeoutMs = ONE_HOUR_MS)
            srv.start(serverScope)
            val client = connect()
            assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"ping"}"""))

            // The reader is back in its wait; the selector thread sleeps toward the idle time (an hour), not for a second.
            waitUntil("the reader waits again") { srv.idleWaitMs() != null }
            val sleepMs = assertNotNull(srv.idleWaitMs())
            assertTrue(sleepMs > ONE_HOUR_MS - 60_000, "the selector sleeps until the idle time is up, not for a second: $sleepMs ms")
        }

    @Test
    fun `a connection that has an exempt verb is not woken at all between events`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer(idleTimeoutMs = ONE_HOUR_MS)
            srv.registerIdleExemptVerbs(listOf("ping"))
            srv.start(serverScope)
            val client = connect()
            assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"ping"}"""))

            // Let the reader reach its wait: a later request is answered by the same reader, so it has gone through it.
            assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"ping"}"""))
            assertEquals(null, srv.idleWaitMs(), "nothing to wake it for: no deadline")
        }

    @Test
    fun `an idle connection is still closed when its idle time is up`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer(idleTimeoutMs = 300)
            srv.start(serverScope)
            val client = connect()
            assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"ping"}"""))

            // The server closes it by itself: the read ends with end of stream (a test timeout, not a sleep, bounds the wait).
            withTimeout(10_000) { assertEquals(null, readLine(client)) }
            waitUntil("its slot is free") { srv.clientCount == 0 }
        }

    // ── the peer watch ──────────────────────────────────────────────────────

    @Test
    fun `a fast request starts no peer watch`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            // A wide watch time takes the shared runner's pauses out of the test: a request that ends within 10 s started no watch.
            srv.peerWatchAfterMs = 10_000
            srv.start(serverScope)
            val client = connect()

            repeat(FAST_REQUESTS) { assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"ping"}""")) }

            assertEquals(0, srv.peerWatchesStarted, "no watch for a request that ended at once")
        }

    @Test
    fun `the armed set holds no channel once every connection ended`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            srv.start(serverScope)
            val clients = (1..3).map { connect().also { c -> assertEquals("""{"ok":true}""", roundTrip(c, """{"verb":"ping"}""")) } }

            // Each reader is back in its wait, armed. The connections end; nothing of them may stay in the selector's maps.
            clients.forEach { runCatching { it.close() } }
            waitUntil("all three connections are gone") { srv.clientCount == 0 }
            assertEquals(0, srv.armedChannels, "no closed connection keeps an arm in the selector")
        }

    // The server's outbound write fails while its reader is armed: the peer stopped reading, but did not close.
    private suspend fun armedConnectionWhoseWritesFail(srv: IpcServer): String {
        var id = ""
        srv.registerHandler("whoami") { connId, _ ->
            id = connId
            """{"ok":true}"""
        }
        srv.start(serverScope)
        val client = connect()
        assertEquals("""{"ok":true}""", roundTrip(client, """{"verb":"whoami"}"""))
        waitUntil("its reader is armed") { srv.armedChannels == 1 }
        // Linux SHUT_RD makes the server's next write to this peer fail at once, so the write-failure teardown of
        // writeToConnection / flushStateDumpTo is reached. On Windows AF_UNIX a small write still succeeds into the
        // send buffer after the peer's SHUT_RD, so that teardown never runs; whether it fires once a write does fail
        // there stays open (gkrost/unidrive-cli#1159) until a Windows machine measures it.
        assumeTrue(
            "Windows AF_UNIX still accepts a small write after the peer's SHUT_RD, so the write-failure teardown is not reached",
            !System.getProperty("os.name").lowercase().contains("win"),
        )
        client.shutdownInput()
        return id
    }

    @Test
    fun `a connection closed by a failed push leaves the selector before the client count`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            val id = armedConnectionWhoseWritesFail(srv)
            val seen = CompletableDeferred<Pair<Int, Int>>()
            srv.registerConnectionCloseListener { seen.complete(srv.clientCount to srv.armedChannels) }

            assertEquals(false, srv.writeToConnection(id, """{"event":"x"}"""))

            assertEquals(0 to 0, withTimeout(10_000) { seen.await() }, "client count and arms of the connection when its close was announced")
        }

    @Test
    fun `a connection closed by a failed state dump leaves the selector before the client count`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            val id = armedConnectionWhoseWritesFail(srv)
            srv.setStateForTest(IpcServer.SyncState(profile = "p"))

            srv.flushStateDumpTo(id)

            assertEquals(0, srv.clientCount)
            assertEquals(0, srv.armedChannels, "no arm outlives the removal of its client")
        }

    @Test
    fun `a request that runs on is watched`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            val release = CompletableDeferred<Unit>()
            srv.registerHandler("stall") { _, _ ->
                release.await()
                """{"ok":true}"""
            }
            srv.start(serverScope)
            val client = connect()

            send(client, """{"verb":"stall"}""")
            waitUntil("the watch of the long request starts") { srv.peerWatchesStarted == 1 }
            release.complete(Unit)
            assertEquals("""{"ok":true}""", readLine(client))
            assertEquals(1, srv.peerWatchesStarted)
        }

    @Test
    fun `a dead peer is still detected without the per-request timer`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            val started = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val closedWhileRunning = CompletableDeferred<String>()
            srv.registerHandler("stall") { _, _ ->
                started.complete(Unit)
                release.await()
                """{"ok":true}"""
            }
            srv.registerConnectionCloseListener { if (started.isCompleted) closedWhileRunning.complete(it) }
            srv.start(serverScope)
            val client = connect()

            send(client, """{"verb":"stall"}""")
            withTimeout(10_000) { started.await() }
            client.close()

            // The close listeners run at once, while the handler still runs: that is what ends the waits of a gone client.
            withTimeout(10_000) { closedWhileRunning.await() }
            assertTrue(!release.isCompleted, "the request is still running")
            release.complete(Unit)
            waitUntil("the connection is removed after the request") { srv.clientCount == 0 }
        }

    @Test
    fun `a dead peer is detected during the second of two requests sent together`() =
        runBlocking(Dispatchers.IO) {
            val srv = newServer()
            val started = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val closedWhileRunning = CompletableDeferred<String>()
            srv.registerHandler("stall") { _, _ ->
                started.complete(Unit)
                release.await()
                """{"ok":true}"""
            }
            srv.registerConnectionCloseListener { if (started.isCompleted) closedWhileRunning.complete(it) }
            srv.start(serverScope)
            val client = connect()

            // One write, two lines: the reader finds both in one read, so the second request has no data event of its own.
            send(client, """{"verb":"ping"}""" + "\n" + """{"verb":"stall"}""")
            withTimeout(10_000) { started.await() }
            client.close()

            withTimeout(10_000) { closedWhileRunning.await() }
            release.complete(Unit)
            Unit
        }

    private companion object {
        const val ONE_HOUR_MS = 3_600_000L
        const val FAST_REQUESTS = 25
    }
}
