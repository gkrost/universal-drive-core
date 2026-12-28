package org.krost.unidrive.engine

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1161 (S7, `engine-core` group): the four WARN lines of [StalePartialSweep] name the sweep root and the partial
 * and record files only as their `LogPath` hash — two of them also carried `e.message`, which holds the clear path
 * again. The clear paths and the messages stay on the DEBUG lines beside them. The tests run on whatever key the
 * process holds, which is enough to prove the hash within one process.
 */
class StalePartialSweepLogPathTest {
    private lateinit var tmp: Path
    private lateinit var root: Path
    private val logger = LoggerFactory.getLogger(StalePartialSweep::class.java) as Logger
    private val appender = ListAppender<ILoggingEvent>()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-stale-partial-logpath")
        root = tmp.resolve("cache")
        appender.start()
        logger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(appender)
        appender.stop()
        tmp.toFile().deleteRecursively()
    }

    private fun warn(): ILoggingEvent = appender.list.first { it.level == Level.WARN }

    private fun debug(): ILoggingEvent = appender.list.first { it.level == Level.DEBUG }

    @Test
    fun `a sweep that cannot walk the root warns with the root hashed and its message only by kind`() {
        val missing = root.resolve("gone")

        StalePartialSweep.sweep(missing, hasRow = { false })

        val warn = warn().formattedMessage
        assertTrue(warn.contains(LogPath.of(missing)), warn)
        assertFalse(warn.contains(missing.toString()), warn)
        assertTrue(warn.contains("NoSuchFileException"), warn)
    }

    @Test
    fun `a sweep that cannot walk the root logs the clear root and the message at debug`() {
        val missing = root.resolve("gone")

        StalePartialSweep.sweep(missing, hasRow = { false })

        // The message of a NoSuchFileException is the path itself: the clear root is there twice.
        val debug = debug().formattedMessage
        assertTrue(debug.contains(missing.toString()), debug)
    }

    @Test
    fun `a record that cannot be read warns with its path hashed`() {
        Files.createDirectories(root)
        val sidecar = root.resolve("report.txt${ResumableStaging.SIDECAR_SUFFIX}")
        Files.writeString(sidecar, "not a resume record")

        StalePartialSweep.sweep(root, hasRow = { false })

        val warn = warn().formattedMessage
        assertTrue(warn.contains(LogPath.of("/report.txt")), warn)
        assertFalse(warn.contains(sidecar.fileName.toString()), warn)
    }

    @Test
    fun `a record that cannot be read logs its clear path at debug`() {
        Files.createDirectories(root)
        val sidecar = root.resolve("report.txt${ResumableStaging.SIDECAR_SUFFIX}")
        Files.writeString(sidecar, "not a resume record")

        StalePartialSweep.sweep(root, hasRow = { false })

        assertTrue(debug().formattedMessage.contains(sidecar.toString()))
    }

    @Test
    fun `a partial without a record warns with its path hashed`() {
        Files.createDirectories(root)
        val partial = root.resolve("report.txt${ResumableStaging.PARTIAL_SUFFIX}")
        Files.writeString(partial, "bytes")

        StalePartialSweep.sweep(root, hasRow = { false })

        val warn = warn().formattedMessage
        assertTrue(warn.contains(LogPath.of("/report.txt")), warn)
        assertFalse(warn.contains(partial.fileName.toString()), warn)
    }

    @Test
    fun `a partial without a record logs its clear path at debug`() {
        Files.createDirectories(root)
        val partial = root.resolve("report.txt${ResumableStaging.PARTIAL_SUFFIX}")
        Files.writeString(partial, "bytes")

        StalePartialSweep.sweep(root, hasRow = { false })

        assertTrue(debug().formattedMessage.contains(partial.toString()))
    }

    @Test
    fun `both warnings of a nested file name the hash of its composed engine key`() {
        val folder = Files.createDirectories(root.resolve("Projekte").resolve("Entwu\u0308rfe"))
        val sidecar = folder.resolve("Pla\u0308ne.txt${ResumableStaging.SIDECAR_SUFFIX}")
        Files.writeString(sidecar, "not a resume record")
        StalePartialSweep.sweep(root, hasRow = { false })
        val record = warn().formattedMessage

        Files.delete(sidecar)
        appender.list.clear()
        Files.writeString(folder.resolve("Pla\u0308ne.txt${ResumableStaging.PARTIAL_SUFFIX}"), "bytes")
        StalePartialSweep.sweep(root, hasRow = { false })
        val partial = warn().formattedMessage

        val key = LogPath.of("/Projekte/Entw\u00fcrfe/Pl\u00e4ne.txt")
        assertTrue("resume record of $key " in record, record)
        assertTrue("download partial of $key " in partial, partial)
    }
}
