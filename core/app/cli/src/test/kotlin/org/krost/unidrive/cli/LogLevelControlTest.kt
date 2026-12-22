package org.krost.unidrive.cli

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/**
 * #1324: the per-group log level of a running daemon. A fresh logback context per test (never the test JVM's), the engine
 * logger at INFO as logback.xml sets it without `UNIDRIVE_LOG_LEVEL`; the timers run on virtual time.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class LogLevelControlTest {
    private val context = LoggerContext().apply { getLogger("org.krost.unidrive").level = Level.INFO }

    private fun TestScope.control() = LogLevelControl(backgroundScope, nowMs = { 1_000_000L + testScheduler.currentTime }, context = context)

    private fun level(logger: String): Level = context.getLogger(logger).effectiveLevel

    private fun LogLevelControl.group(name: String) = state().single { it.group == name }

    @Test
    fun `every group starts at the configured level with no timer, in the fixed order`() =
        runTest {
            val state = control().state()
            assertEquals(LogLevelPolicy.GROUPS.keys.toList(), state.map { it.group })
            state.forEach {
                assertEquals("info", it.level, it.group)
                assertEquals("info", it.configured, it.group)
                assertNull(it.revertAtMs, it.group)
            }
        }

    @Test
    fun `a level finer than info reverts after its ttl, and only that group moves`() =
        runTest {
            val c = control()
            c.set("sync", "debug", 120_000L)

            assertEquals(Level.DEBUG, level("org.krost.unidrive.sync.IpcServer"))
            assertEquals(Level.DEBUG, level("org.krost.unidrive.engine.RemoteGather"), "every logger of the group")
            assertEquals(Level.INFO, level("org.krost.unidrive.hydration.MountEngine"))
            assertEquals(1_000_000L + 120_000L, c.group("sync").revertAtMs)

            advanceTimeBy(119_999L)
            runCurrent()
            assertEquals(Level.DEBUG, level("org.krost.unidrive.sync.IpcServer"))
            advanceTimeBy(2L)
            runCurrent()
            assertEquals(Level.INFO, level("org.krost.unidrive.sync.IpcServer"), "back at the configured level")
            assertNull(c.group("sync").revertAtMs)
        }

    @Test
    fun `a finer level without a ttl still reverts after the default ten minutes`() =
        runTest {
            val c = control()
            c.set("providers", "trace", null)
            assertEquals(Level.TRACE, level("org.krost.unidrive.onedrive.GraphApiService"))

            advanceTimeBy(LogLevelPolicy.DEFAULT_TTL_MS + 1)
            runCurrent()
            assertEquals(Level.INFO, level("org.krost.unidrive.onedrive.GraphApiService"))
        }

    @Test
    fun `info or a coarser level without a ttl holds until a reset`() =
        runTest {
            val c = control()
            c.set("http", "warn", null)
            assertNull(c.group("http").revertAtMs)

            advanceTimeBy(LogLevelPolicy.MAX_TTL_MS * 2)
            runCurrent()
            assertEquals(Level.WARN, level("org.krost.unidrive.http.RequestId"))
            c.reset("http")
            assertEquals(Level.INFO, level("org.krost.unidrive.http.RequestId"))
        }

    @Test
    fun `a second set replaces the first timer and a reset of all stops every timer`() =
        runTest {
            val c = control()
            c.set("sync", "debug", 60_000L)
            c.set("sync", "trace", 600_000L)

            advanceTimeBy(61_000L)
            runCurrent()
            assertEquals(Level.TRACE, level("org.krost.unidrive.sync.X"), "the first set's timer is gone")

            c.set("hydration", "debug", 60_000L)
            c.reset(null)
            assertEquals(Level.INFO, level("org.krost.unidrive.sync.X"))
            assertEquals(Level.INFO, level("org.krost.unidrive.hydration.X"))
            c.state().forEach { assertNull(it.revertAtMs, it.group) }
        }

    @Test
    fun `the engine group moves every group that is not set, and its reset returns the configured level`() =
        runTest {
            val c = control()
            c.set("hydration", "warn", null)
            c.set("engine", "debug", 30_000L)

            assertEquals(Level.DEBUG, level("org.krost.unidrive.sync.X"))
            assertEquals(Level.WARN, level("org.krost.unidrive.hydration.X"), "a group set on its own keeps its level")
            assertEquals("debug", c.group("daemon").level)
            assertEquals("info", c.group("daemon").configured)

            advanceTimeBy(30_001L)
            runCurrent()
            assertEquals(Level.INFO, context.getLogger("org.krost.unidrive").level)
        }

    @Test
    fun `the configured level is the engine logger's level at the start`() =
        runTest {
            context.getLogger("org.krost.unidrive").level = Level.WARN
            val c = control()
            c.set("sync", "debug", 1_000L)
            advanceTimeBy(1_001L)
            runCurrent()

            assertEquals("warn", c.group("sync").configured)
            assertEquals(Level.WARN, level("org.krost.unidrive.sync.X"))
        }
}
