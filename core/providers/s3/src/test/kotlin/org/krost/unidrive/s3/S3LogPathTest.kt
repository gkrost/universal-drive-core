package org.krost.unidrive.s3

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.toByteArray
import io.ktor.http.HttpMethod
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.krost.unidrive.http.UploadWatchdogException
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #1161 (S7, `providers` group, s3): every WARN and INFO that names an object key, a listing key or a multipart
 * record's file name names it only as its `LogPath` hash; the clear text and the full message stay on the DEBUG
 * line beside it. The guard never sees these sites (`key`, `fileName` under its pattern), so these tests are
 * their only enforcement. The tests run on `LogPath`'s per-process fallback key — no [LogPath.use] here.
 */
class S3LogPathTest {
    private val dir = TestScratch.directory("s3-logpath")
    private val mib = 1024L * 1024

    private lateinit var apiAppender: ListAppender<ILoggingEvent>
    private lateinit var providerAppender: ListAppender<ILoggingEvent>
    private lateinit var storeAppender: ListAppender<ILoggingEvent>

    @BeforeTest
    fun setUp() {
        apiAppender = attach(S3Api::class.java)
        providerAppender = attach(S3Provider::class.java)
        storeAppender = attach(MultipartStore::class.java)
    }

    @AfterTest
    fun tearDown() {
        detach(S3Api::class.java, apiAppender)
        detach(S3Provider::class.java, providerAppender)
        detach(MultipartStore::class.java, storeAppender)
    }

    private fun attach(type: Class<*>): ListAppender<ILoggingEvent> {
        val appender = ListAppender<ILoggingEvent>().also { it.start() }
        (LoggerFactory.getLogger(type) as Logger).addAppender(appender)
        return appender
    }

    private fun detach(
        type: Class<*>,
        appender: ListAppender<ILoggingEvent>,
    ) {
        (LoggerFactory.getLogger(type) as Logger).detachAppender(appender)
        appender.stop()
    }

    private fun config() = S3Config("b", "us-east-1", "http://localhost:9000", "AK", "SK", dir, multipartThreshold = mib, minPartSize = mib)

    private fun line(
        appender: ListAppender<ILoggingEvent>,
        level: String,
        prefix: String,
    ): String =
        appender.list
            .firstOrNull { it.level.levelStr == level && it.formattedMessage.startsWith(prefix) }
            ?.formattedMessage
            ?: error("no $level starting '$prefix'; got ${appender.list.map { "${it.level}: ${it.formattedMessage}" }}")

    // ── S3Api: the retry of a retryable answer names the key ────────────────────────────────

    /** A PUT that first draws a scripted 500: the retry warn of the send loop names the key. */
    private suspend fun putWithOneRetry(fake: FakeS3) {
        val file = localFile("docs/keep.txt").also { Files.createDirectories(it.parent); Files.write(it, "g".toByteArray()) }
        fake.failures += Triple({ r: FakeS3.Request -> r.method == HttpMethod.Put }, 500, "InternalError")
        val api = S3Api(config(), fake.engine)
        try {
            api.put("docs/keep.txt", file)
        } finally {
            api.close()
        }
    }

    @Test
    fun `an answer retry warns with the key hash and no clear key`() =
        runTest {
            putWithOneRetry(FakeS3())

            val warn = line(apiAppender, "WARN", "S3 answered")
            assertTrue(warn.contains(LogPath.of("docs/keep.txt")), warn)
            assertFalse(warn.contains("docs"), warn)
        }

    @Test
    fun `an answer retry names the key in clear at debug`() =
        runTest {
            putWithOneRetry(FakeS3())

            val debug = line(apiAppender, "DEBUG", "S3 answered")
            assertTrue(debug.contains("docs/keep.txt"), debug)
        }

    // ── S3Provider: the multipart abort that failed names the key ───────────────────────────

    @Test
    fun `a failed multipart abort warns with the key hash and no clear key`() =
        runTest {
            val fake = FakeS3()
            leaveOpen(fake, "old.bin")
            val provider = S3Provider(config(), fake.engine)
            fake.failures +=
                Triple({ r: FakeS3.Request -> r.method == HttpMethod.Delete && r.query.containsKey("uploadId") }, 403, "AccessDenied")

            provider.discardStagedUpload(localFile("old.bin").toString())

            val warn = line(providerAppender, "WARN", "Could not abort the multipart upload")
            assertTrue(warn.contains(LogPath.of("old.bin")), warn)
            assertFalse(warn.contains("old.bin"), warn)
        }

    @Test
    fun `a failed multipart abort names the key and the message at debug`() =
        runTest {
            val fake = FakeS3()
            leaveOpen(fake, "old.bin")
            val provider = S3Provider(config(), fake.engine)
            fake.failures +=
                Triple({ r: FakeS3.Request -> r.method == HttpMethod.Delete && r.query.containsKey("uploadId") }, 403, "AccessDenied")

            provider.discardStagedUpload(localFile("old.bin").toString())

            val debug = line(providerAppender, "DEBUG", "Could not abort the multipart upload")
            assertTrue(debug.contains("old.bin"), debug)
        }

    // ── S3Provider: the dot-segment keys a listing leaves out name the key ──────────────────

    @Test
    fun `a left-out dot segment key warns with the key hash and no clear key`() =
        runTest {
            val fake = FakeS3()
            fake.put("good.txt", "g")
            fake.objects["odd/../leak.txt"] =
                FakeS3.Obj("x".toByteArray(), 1L, "deadbeefdeadbeef", emptyMap(), Instant.parse("2026-01-01T00:00:00Z"))
            val provider = S3Provider(config(), fake.engine)

            provider.listChildren("/")

            val warn = line(providerAppender, "WARN", "Leaving out S3 key")
            assertTrue(warn.contains(LogPath.of("odd/../leak.txt")), warn)
            assertFalse(warn.contains("odd"), warn)
            assertFalse(warn.contains("leak"), warn)
        }

    @Test
    fun `a left-out dot segment key is named in clear at debug`() =
        runTest {
            val fake = FakeS3()
            fake.put("good.txt", "g")
            fake.objects["odd/../leak.txt"] =
                FakeS3.Obj("x".toByteArray(), 1L, "deadbeefdeadbeef", emptyMap(), Instant.parse("2026-01-01T00:00:00Z"))
            val provider = S3Provider(config(), fake.engine)

            provider.listChildren("/")

            val debug = line(providerAppender, "DEBUG", "Leaving out S3 key")
            assertTrue(debug.contains("odd/../leak.txt"), debug)
        }

    // ── S3Provider: the INFO lines of a create, a resume, the stale sweep and a folder move ─

    /** The one INFO line with [text] carries only the hash of [key], and the DEBUG line beside it the key itself. */
    private fun assertInfoHashesKey(
        key: String,
        text: String,
    ) {
        val (info, debug) =
            listOf("INFO", "DEBUG").map { level ->
                providerAppender.list.map { it.level.levelStr to it.formattedMessage }.filter { it.first == level && text in it.second }.map { it.second }
            }
        assertEquals(1, info.size, "one INFO with '$text': $info")
        assertTrue("'${LogPath.of(key)}'" in info.single(), info.single())
        assertFalse(key in info.single(), info.single())
        assertEquals(1, debug.size, "one DEBUG with '$text': $debug")
        assertTrue("'$key'" in debug.single(), debug.single())
    }

    @Test
    fun `a refused create guard logs the key hash at info and the key at debug`() =
        runTest {
            val fake = FakeS3()
            fake.failures += Triple({ r: FakeS3.Request -> r.headers.containsKey("if-none-match") }, 501, "NotImplemented")

            S3Provider(config(), fake.engine).upload(localFile("new.txt").also { Files.write(it, "n".toByteArray()) }, "/new.txt")

            assertInfoHashesKey("new.txt", "S3 refused If-None-Match on")
        }

    @Test
    fun `a resumed multipart upload logs the key hash at info and the key at debug`() =
        runTest {
            val fake = FakeS3()
            leaveOpen(fake, "big.bin")

            S3Provider(config(), fake.engine).upload(localFile("big.bin"), "/big.bin")

            assertInfoHashesKey("big.bin", "Resuming the multipart upload of")
        }

    @Test
    fun `a stale multipart abort logs the key hash at info and the key at debug`() =
        runTest {
            val fake = FakeS3()
            leaveOpen(fake, "old.bin")
            Files.list(dir.resolve("s3-uploads")).use { it.toList() }.filter { it.toString().endsWith(".json") }.forEach {
                Files.writeString(it, Files.readString(it).replace(Regex("\"savedAtMillis\":\\d+"), "\"savedAtMillis\":1"))
            }

            val next = localFile("next.bin").also { Files.write(it, ByteArray((2 * mib).toInt())) }
            S3Provider(config(), fake.engine).upload(next, "/next.bin")

            assertInfoHashesKey("old.bin", "Aborting the multipart upload of")
        }

    @Test
    fun `a key gone during a folder move logs its hash at info and the key at debug`() =
        runTest {
            val fake = FakeS3()
            fake.put("d/a.txt", "a")
            fake.put("d/b.txt", "b")
            fake.failures += Triple({ r: FakeS3.Request -> r.headers["x-amz-copy-source"]?.endsWith("d/a.txt") == true }, 404, "NoSuchKey")

            S3Provider(config(), fake.engine).move("/d", "/e")

            assertInfoHashesKey("d/a.txt", "is gone since the listing")
            assertEquals("b", fake.text("e/b.txt"), "the move copies the rest")
            assertNull(fake.text("d/b.txt"), "the move removes the source it copied")
        }

    // ── S3Api: the upload the watchdog cut names the key through its message ────────────────

    @Test
    fun `a watchdog cut warns with the exception kind and no clear key`() {
        val engine =
            MockEngine { request ->
                request.body.toByteArray()
                awaitCancellation()
            }
        val api =
            S3Api(
                config(),
                engine,
                uploadWatchdog = UploadWatchdogLimits(idleWindowMs = 2_000, responseWaitFloorMs = 300, tickMs = 25),
            )
        try {
            val file = localFile("a.bin").also { Files.write(it, ByteArray(1024)) }
            runBlocking {
                withTimeout(30_000) {
                    assertFailsWith<UploadWatchdogException> { api.put("a.bin", file) }
                }
            }

            val warn = line(apiAppender, "WARN", "S3 upload watchdog")
            assertTrue(warn.contains("UploadWatchdogException"), warn)
            assertFalse(warn.contains("a.bin"), warn)
        } finally {
            api.close()
        }
    }

    @Test
    fun `a watchdog cut names the key and its message at debug`() {
        val engine =
            MockEngine { request ->
                request.body.toByteArray()
                awaitCancellation()
            }
        val api =
            S3Api(
                config(),
                engine,
                uploadWatchdog = UploadWatchdogLimits(idleWindowMs = 2_000, responseWaitFloorMs = 300, tickMs = 25),
            )
        try {
            val file = localFile("a.bin").also { Files.write(it, ByteArray(1024)) }
            runBlocking {
                withTimeout(30_000) {
                    assertFailsWith<UploadWatchdogException> { api.put("a.bin", file) }
                }
            }

            val debug = line(apiAppender, "DEBUG", "S3 upload watchdog")
            assertTrue(debug.contains("a.bin"), debug)
        } finally {
            api.close()
        }
    }

    // ── LegacyMultipartRecords: the set-aside record's file name ────────────────────────────

    @Test
    fun `an unreadable legacy record warns with the file name hash and no clear name`() {
        val file = localFile("gone.upload")

        LegacyMultipartRecords.read(file, { throw IllegalArgumentException("missing multipart property: key") })

        val warn = line(storeAppender, "WARN", "S3 multipart record")
        assertTrue(warn.contains(LogPath.of("gone.upload")), warn)
        assertFalse(warn.contains("gone"), warn)
    }

    @Test
    fun `an unreadable legacy record names the file at debug`() {
        val file = localFile("gone.upload")

        LegacyMultipartRecords.read(file, { throw IllegalArgumentException("missing multipart property: key") })

        val debug = line(storeAppender, "DEBUG", "S3 multipart record")
        assertTrue(debug.contains("gone.upload"), debug)
    }

    @Test
    fun `a record that cannot be set aside warns with the file name hash and no clear name`() {
        LegacyMultipartRecords.setAside(dir.resolve("missing.upload"))

        val warn = line(storeAppender, "WARN", "S3 multipart record")
        assertTrue(warn.contains(LogPath.of("missing.upload")), warn)
        assertFalse(warn.contains("missing"), warn)
    }

    @Test
    fun `a record that cannot be set aside names the file at debug`() {
        LegacyMultipartRecords.setAside(dir.resolve("missing.upload"))

        val debug = line(storeAppender, "DEBUG", "S3 multipart record")
        assertTrue(debug.contains("missing.upload"), debug)
    }

    // ── harness ─────────────────────────────────────────────────────────────────────────────

    private fun localFile(name: String): Path = dir.resolve(name).also { Files.createDirectories(it.parent) }

    /** Uploads a multipart-sized file whose part PUT is refused: the record stays open for its resume. */
    private suspend fun leaveOpen(
        fake: FakeS3,
        name: String,
    ) {
        val file = localFile(name).also { Files.write(it, ByteArray((2 * mib).toInt()) { i -> i.toByte() }) }
        fake.failures += Triple({ r: FakeS3.Request -> r.query.containsKey("partNumber") }, 403, "AccessDenied")
        assertFailsWith<Exception> { S3Provider(config(), fake.engine).upload(file, "/$name") }
        assertEquals(1, fake.openUploads, "the failed upload stays open for its resume")
    }
}
