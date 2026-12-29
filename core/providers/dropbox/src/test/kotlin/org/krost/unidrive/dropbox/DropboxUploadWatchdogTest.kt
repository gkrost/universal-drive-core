package org.krost.unidrive.dropbox

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.toByteArray
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.http.UploadWatchdogException
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.http.progressTrackingBody
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory

/**
 * A content-host upload that Dropbox never answers is cut by the write-progress watchdog after the response wait, not
 * after the whole request budget (tens of minutes at the floor throughput).
 */
class DropboxUploadWatchdogTest {
    @Test
    fun `an upload whose answer never comes is cut after the response wait`() {
        val engine =
            MockEngine { request ->
                request.body.toByteArray()
                awaitCancellation()
            }
        val api =
            DropboxApi(
                DropboxConfig(appKey = "key", tokenPath = TestScratch.directory("dbx-watchdog")),
                { _, _ -> "tok" },
                engine = engine,
                uploadWatchdog = UploadWatchdogLimits(idleWindowMs = 2_000, responseWaitFloorMs = 300, tickMs = 25),
            )

        val cut =
            runBlocking {
                withTimeout(30_000) {
                    assertFailsWith<UploadWatchdogException> {
                        api.contentWatched("files/upload", DropboxApi.obj("path" to "/a.bin"), 4L) { progressTrackingBody(byteArrayOf(1, 2, 3, 4), it) }
                    }
                }
            }
        api.close()

        assertEquals(UploadWatchdogException.Reason.NO_RESPONSE, cut.reason)
    }

    @Test
    fun `a cut upload warns with the class and reason and keeps the message for debug`() {
        val engine =
            MockEngine { request ->
                request.body.toByteArray()
                awaitCancellation()
            }
        val api =
            DropboxApi(
                DropboxConfig(appKey = "key", tokenPath = TestScratch.directory("dbx-watchdog-log")),
                { _, _ -> "tok" },
                engine = engine,
                uploadWatchdog = UploadWatchdogLimits(idleWindowMs = 2_000, responseWaitFloorMs = 300, tickMs = 25),
            )
        val logger = LoggerFactory.getLogger(DropboxApi::class.java) as ch.qos.logback.classic.Logger
        val level = logger.level
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(appender)
        logger.level = ch.qos.logback.classic.Level.DEBUG
        try {
            val cut =
                runBlocking {
                    withTimeout(30_000) {
                        assertFailsWith<UploadWatchdogException> {
                            api.contentWatched("files/upload", DropboxApi.obj("path" to "/a.bin"), 4L) { progressTrackingBody(byteArrayOf(1), it) }
                        }
                    }
                }

            val lines = appender.list.map { it.level.toString() to it.formattedMessage }
            val line = lines.single { it.first == "WARN" }.second
            assertTrue("UploadWatchdogException" in line, line)
            assertFalse("${cut.message}" in line, line)
            assertTrue(lines.any { it.first == "DEBUG" && "${cut.message}" in it.second }, lines.toString())
        } finally {
            api.close()
            logger.detachAppender(appender)
            logger.level = level
            appender.stop()
        }
    }
}
