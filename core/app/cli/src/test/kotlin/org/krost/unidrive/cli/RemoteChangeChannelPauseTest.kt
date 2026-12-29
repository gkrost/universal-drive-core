package org.krost.unidrive.cli

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.hydration.PauseGate
import java.lang.reflect.Proxy
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import org.slf4j.LoggerFactory

/** gkrost/unidrive-cli#1083: the provider's push channel is told about every pause and resume, in order. */
class RemoteChangeChannelPauseTest {
    @Test
    fun `the provider is told pause then resume in the order they happened`() =
        runBlocking {
            val told = CopyOnWriteArrayList<Boolean>()
            val done = CompletableDeferred<Unit>()
            val provider =
                Proxy.newProxyInstance(javaClass.classLoader, arrayOf(CloudProvider::class.java)) { _, method, args ->
                    if (method.name == "onRemoteChangePaused") {
                        told += args[0] as Boolean
                        if (told.size == 3) done.complete(Unit)
                    }
                    null
                } as CloudProvider
            val gate = PauseGate()
            val scope = CoroutineScope(Dispatchers.Default)
            try {
                RemoteChangeChannelPause.attach(provider, gate, scope)

                gate.pause("user", auto = false)
                gate.resume()
                gate.pause("quota", auto = true)
                withTimeout(5_000) { done.await() }

                assertEquals(listOf(true, false, true), told.toList())
            } finally {
                scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
            }
        }

    @Test
    fun `a pause that landed before attach closes the channel`() =
        runBlocking {
            val told = CopyOnWriteArrayList<Boolean>()
            val done = CompletableDeferred<Unit>()
            val provider =
                Proxy.newProxyInstance(javaClass.classLoader, arrayOf(CloudProvider::class.java)) { _, method, args ->
                    if (method.name == "onRemoteChangePaused") {
                        told += args[0] as Boolean
                        done.complete(Unit)
                    }
                    null
                } as CloudProvider
            val gate = PauseGate()
            gate.pause("user", auto = false)
            val scope = CoroutineScope(Dispatchers.Default)
            try {
                RemoteChangeChannelPause.attach(provider, gate, scope)
                withTimeout(5_000) { done.await() }

                assertEquals(listOf(true), told.toList())
            } finally {
                scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
            }
        }

    @Test
    fun `a push channel that does not follow logs the class and keeps the message for debug`() =
        runBlocking {
            val done = CompletableDeferred<Unit>()
            var calls = 0
            val provider =
                Proxy.newProxyInstance(javaClass.classLoader, arrayOf(CloudProvider::class.java)) { _, method, _ ->
                    if (method.name == "onRemoteChangePaused") {
                        if (++calls == 1) error("no channel for plan.txt")
                        done.complete(Unit)
                    }
                    null
                } as CloudProvider
            val gate = PauseGate()
            val scope = CoroutineScope(Dispatchers.Default)
            val logger = LoggerFactory.getLogger(RemoteChangeChannelPause::class.java) as ch.qos.logback.classic.Logger
            val level = logger.level
            val appender = ListAppender<ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            logger.level = ch.qos.logback.classic.Level.DEBUG
            try {
                RemoteChangeChannelPause.attach(provider, gate, scope)
                gate.pause("user", auto = false)
                gate.resume()
                withTimeout(5_000) { done.await() }

                val lines = appender.list.map { it.level.toString() to it.formattedMessage }
                val line = lines.single { it.first == "WARN" }.second
                assertTrue("IllegalStateException" in line, line)
                assertFalse("plan.txt" in line, line)
                assertTrue(lines.any { it.first == "DEBUG" && "plan.txt" in it.second }, lines.toString())
            } finally {
                scope.coroutineContext[kotlinx.coroutines.Job]?.cancel()
                logger.detachAppender(appender)
                logger.level = level
                appender.stop()
            }
        }
}
