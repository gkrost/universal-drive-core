package org.krost.unidrive.io

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LogPathLinesTest {
    private val logger = LoggerFactory.getLogger("org.krost.unidrive.io.LogPathLinesTest") as Logger
    private val appender = ListAppender<ILoggingEvent>().apply { start() }

    init {
        logger.level = Level.DEBUG
        logger.addAppender(appender)
        LogPath.use(TestScratch.directory("log-path-lines").also { Files.createDirectories(it) })
    }

    @AfterTest
    fun detach() {
        logger.detachAppender(appender)
        logger.level = null
        LogPath.reset()
    }

    private fun lines(level: Level) = appender.list.filter { it.level == level }

    @Test
    fun `a warn names the path by its hash and the debug line beside it names it clear`() {
        LogPath.warn(logger, "Skipping {} ({} bytes)", LogPath.hashed("/Docs/report.pdf"), 12)

        val warn = lines(Level.WARN).single().formattedMessage
        assertEquals("Skipping ${LogPath.of("/Docs/report.pdf")} (12 bytes)", warn)
        assertFalse("report.pdf" in warn, warn)
        assertEquals("Skipping /Docs/report.pdf (12 bytes)", lines(Level.DEBUG).single().formattedMessage)
    }

    @Test
    fun `error and info do the same`() {
        LogPath.error(logger, "Failed {}", LogPath.hashed("/a/b.txt"))
        LogPath.info(logger, "Done {}", LogPath.hashed("/a/b.txt"))

        assertEquals("Failed ${LogPath.of("/a/b.txt")}", lines(Level.ERROR).single().formattedMessage)
        assertEquals("Done ${LogPath.of("/a/b.txt")}", lines(Level.INFO).single().formattedMessage)
        assertEquals(listOf("Failed /a/b.txt", "Done /a/b.txt"), lines(Level.DEBUG).map { it.formattedMessage })
    }

    @Test
    fun `a path with a shown text is hashed as itself and shown as that text at debug`() {
        LogPath.info(logger, "Done {}", LogPath.hashed("/a\nb.txt", "/a?b.txt"))

        assertEquals("Done ${LogPath.of("/a\nb.txt")}", lines(Level.INFO).single().formattedMessage)
        assertEquals("Done /a?b.txt", lines(Level.DEBUG).single().formattedMessage)
    }

    @Test
    fun `a detail stays off the warn, and an exception passed as detail has its message and trace at debug only`() {
        val e = IllegalStateException("no such file /Docs/report.pdf")

        LogPath.warn(
            logger,
            "Failed for {}: {}: {}",
            LogPath.hashed("/Docs/report.pdf"),
            e.javaClass.simpleName,
            LogPath.atDebug(e.message),
            LogPath.atDebug(e),
        )

        val warn = lines(Level.WARN).single()
        assertFalse("report.pdf" in warn.formattedMessage, warn.formattedMessage)
        assertNull(warn.throwableProxy)
        assertTrue("IllegalStateException: (at DEBUG)" in warn.formattedMessage, warn.formattedMessage)
        val debug = lines(Level.DEBUG).single()
        assertTrue("no such file /Docs/report.pdf" in debug.formattedMessage, debug.formattedMessage)
        assertEquals(e.message, assertNotNull(debug.throwableProxy).message)
    }

    @Test
    fun `no debug line is made when debug is off`() {
        logger.level = Level.INFO

        LogPath.warn(logger, "x {}", LogPath.hashed("/a"))

        assertEquals(1, appender.list.size)
    }

    @Test
    fun `an argument that is not marked is passed through`() {
        LogPath.warn(logger, "{} {} {}", 1, null, "plain")

        assertEquals("1 null plain", lines(Level.WARN).single().formattedMessage)
    }

    @Test
    fun `a missing path or detail never throws`() {
        LogPath.warn(logger, "x {} {}", LogPath.hashed(null), LogPath.atDebug(null))

        assertEquals("x ${LogPath.of("null")} (at DEBUG)", lines(Level.WARN).single().formattedMessage)
        assertEquals("x null null", lines(Level.DEBUG).single().formattedMessage)
    }

    // A list whose walks are counted: each joinToString over it is one iterator() call.
    private class CountingList(
        private val items: List<String>,
    ) : AbstractCollection<String>() {
        var walks = 0
        override val size: Int get() = items.size

        override fun iterator(): Iterator<String> {
            walks++
            return items.iterator()
        }
    }

    @Test
    fun `a list of paths is walked once for the warn when debug is off`() {
        logger.level = Level.INFO
        val paths = CountingList(listOf("/a", "/b"))

        LogPath.warn(logger, "held {}", LogPath.hashedList(paths))

        assertEquals("held ${LogPath.of("/a")},${LogPath.of("/b")}", lines(Level.WARN).single().formattedMessage)
        assertEquals(1, paths.walks, "the clear list is not joined for a DEBUG line that is off")
    }

    @Test
    fun `a list of paths is not walked when its level and debug are off`() {
        logger.level = Level.OFF
        val paths = CountingList(listOf("/a", "/b"))

        LogPath.error(logger, "held {}", LogPath.hashedList(paths))
        LogPath.warn(logger, "held {}", LogPath.hashedList(paths))
        LogPath.info(logger, "held {}", LogPath.hashedList(paths))

        assertEquals(0, appender.list.size)
        assertEquals(0, paths.walks, "no text is made for a line that does not go out")
    }

    @Test
    fun `a list of paths at debug names each path in clear and the suffix`() {
        LogPath.warn(logger, "held {}", LogPath.hashedList(listOf("/a", "/b"), ",… (3 more)"))

        assertEquals("held ${LogPath.of("/a")},${LogPath.of("/b")},… (3 more)", lines(Level.WARN).single().formattedMessage)
        assertEquals("held /a,/b,… (3 more)", lines(Level.DEBUG).single().formattedMessage)
    }
}
