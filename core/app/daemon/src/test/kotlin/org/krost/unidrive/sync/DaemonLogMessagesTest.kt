package org.krost.unidrive.sync

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.ProviderException
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** #1161: a WARN line of the daemon infrastructure names the exception's class; its message stands at DEBUG only. */
@OptIn(ExperimentalCoroutinesApi::class)
class DaemonLogMessagesTest {
    @Test
    fun `a post-reply hook that throws is logged by class, its message at DEBUG`() {
        val lines =
            linesOfServer("post-reply hook") { server, client ->
                server.registerHandler("subscribe") { connId, _ ->
                    server.scheduleAfterReply(connId) { throw IOException("cannot read $SECRET") }
                    """{"ok":true}"""
                }
                client.send("""{"verb":"subscribe"}""")
            }
        assertMessageAtDebugOnly(lines, "threw: IOException: (at DEBUG)", "cannot read $SECRET")
    }

    @Test
    fun `a reply that cannot be written is logged by class, its message at DEBUG`() {
        val lines =
            linesOfServer("reply write failed") { server, client ->
                server.registerHandler("gone") { _, _ ->
                    client.close()
                    """{"ok":true,"filler":"${"x".repeat(4 * 1024 * 1024)}"}"""
                }
                client.send("""{"verb":"gone"}""")
            }
        val warn = lines.single { it.level == Level.WARN }.formattedMessage
        val debug = lines.single { it.level == Level.DEBUG }.formattedMessage
        assertTrue(Regex("""closing the connection: \w*Exception: \(at DEBUG\)$""").containsMatchIn(warn), warn)
        assertFalse("(at DEBUG)" in debug, debug)
    }

    @Test
    fun `a failed webhook renewal is logged by class and status, its message at DEBUG`() =
        runTest {
            val now = Instant.parse("2026-04-20T12:00:00Z")
            val store = SubscriptionStore(TestScratch.directory("ud-1161-renewal").resolve("state.db")).also { it.initialize() }
            try {
                store.save("p1", "sub-1", now.plusSeconds(25 * 3600))
                val scheduler =
                    SubscriptionRenewalScheduler(
                        scope = this,
                        store = store,
                        renew = { throw ProviderException("cannot renew $SECRET", httpStatus = 503) },
                        clock = Clock.fixed(now, ZoneOffset.UTC),
                    )
                val lines =
                    linesOf(SubscriptionRenewalScheduler::class.java, "renewal failed") {
                        scheduler.schedule("p1")
                        advanceUntilIdle()
                    }
                assertMessageAtDebugOnly(lines, "ProviderException 503: (at DEBUG)", "cannot renew $SECRET")
            } finally {
                store.close()
            }
        }

    private fun assertMessageAtDebugOnly(
        lines: List<ILoggingEvent>,
        shown: String,
        message: String,
    ) {
        val warn = lines.single { it.level == Level.WARN }.formattedMessage
        assertTrue(warn.endsWith(shown), warn)
        assertFalse(SECRET in warn, warn)
        assertEquals(1, lines.count { it.level == Level.DEBUG && message in it.formattedMessage }, "the message stands at DEBUG")
    }

    private fun linesOfServer(
        site: String,
        act: (IpcServer, SocketChannel) -> Unit,
    ): List<ILoggingEvent> {
        val socket = TestScratch.directory("ud-1161-ipc").resolve("s.sock")
        val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val server = IpcServer(socket, maxClients = 8, idleTimeoutMs = 0)
        return try {
            runBlocking(Dispatchers.IO) {
                linesOf(IpcServer::class.java, site) { bothOut ->
                    server.start(scope)
                    SocketChannel.open(StandardProtocolFamily.UNIX).use { client ->
                        client.connect(UnixDomainSocketAddress.of(socket))
                        act(server, client)
                        withTimeout(10_000) { bothOut.await() }
                    }
                }
            }
        } finally {
            scope.cancel()
            server.close()
        }
    }

    /** The lines of [of] that contain [site] while [act] runs; its argument completes once two of them, WARN and DEBUG, are out. */
    private suspend fun linesOf(
        of: Class<*>,
        site: String,
        act: suspend (CompletableDeferred<Unit>) -> Unit,
    ): List<ILoggingEvent> {
        val logger = LoggerFactory.getLogger(of) as Logger
        val seen = CopyOnWriteArrayList<ILoggingEvent>()
        val bothOut = CompletableDeferred<Unit>()
        val appender =
            object : AppenderBase<ILoggingEvent>() {
                override fun append(event: ILoggingEvent) {
                    if (site !in event.formattedMessage) return
                    seen += event
                    if (seen.size == 2) bothOut.complete(Unit)
                }
            }
        appender.start()
        val oldLevel = logger.level
        logger.level = Level.DEBUG
        logger.addAppender(appender)
        try {
            act(bothOut)
        } finally {
            logger.detachAppender(appender)
            logger.level = oldLevel
        }
        return seen
    }

    private fun SocketChannel.send(request: String) {
        val bytes = ByteBuffer.wrap((request + "\n").toByteArray(Charsets.UTF_8))
        while (bytes.hasRemaining()) write(bytes)
    }

    private companion object {
        const val SECRET = "/Private/plan.txt"
    }
}
