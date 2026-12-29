package org.krost.unidrive.hydration

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** #1161: the reading's failure reaches the WARN line by its class; its message, which can quote a path, stays at DEBUG. */
class UploadSnapshotCacheLogTest {
    @Test
    fun `a failed reading logs the class and keeps the message for debug`() {
        val logger = LoggerFactory.getLogger(UploadSnapshotCacheLogTest::class.java) as ch.qos.logback.classic.Logger
        val level = logger.level
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        logger.level = ch.qos.logback.classic.Level.DEBUG
        try {
            val cache =
                UploadSnapshotCache(
                    scope = CoroutineScope(Dispatchers.Default),
                    log = logger,
                    inputs = { throw IOException("cannot stat plan.txt") },
                    take = { error("no reading without inputs") },
                )
            runBlocking { cache.current(30_000) }

            val lines = appender.list.map { it.level.toString() to it.formattedMessage }
            val line = lines.single { it.first == "WARN" }.second
            assertTrue("IOException" in line, line)
            assertFalse("plan.txt" in line, line)
            assertTrue(lines.any { it.first == "DEBUG" && "plan.txt" in it.second }, lines.toString())
        } finally {
            logger.detachAppender(appender)
            logger.level = level
            appender.stop()
        }
    }
}
