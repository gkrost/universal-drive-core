package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import io.ktor.utils.io.writer
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import org.junit.Assume.assumeTrue
import org.krost.unidrive.PermanentDownloadFailureException
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.testing.StagedReset
import org.krost.unidrive.testing.TestScratch
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.channels.OverlappingFileLockException
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.PosixFilePermission
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #845 (#748-6): a OneDrive download that breaks in the middle of the body keeps what arrived and asks for the rest with a
 * `Range` request against the download URL, instead of starting from byte 0. The size check and the quickXorHash check run
 * over the whole result, so a resume that is wrong fails closed.
 *
 * The fake CDN breaks the first body after at most [BREAK_AT] bytes and then behaves as each test says.
 */
class OneDriveDownloadResumeTest {
    private val itemId = "item-1"
    private val cdnUrl = "https://fake-cdn.sharepoint.com/dl/item-1"

    // A body that is not a multiple of anything: 4000 bytes of a pattern with no period that divides the break point.
    private val contentA = ByteArray(4_000) { ((it * 7 + it / 13) % 251).toByte() }
    private val contentB = ByteArray(4_000) { ((it * 11 + it / 7 + 3) % 251).toByte() }

    private var content = contentA
    private var eTag = "etag-A"
    private val contentRequests = mutableListOf<String?>() // the Range header of each content GET (null: none)
    private lateinit var dir: Path
    private lateinit var destination: Path

    // What the fake CDN does with the n-th content request (0-based), when the test does not say otherwise.
    private var onContent: suspend MockRequestHandleScope.(Int, String?) -> HttpResponseData = { n, range -> default(n, range) }

    @AfterTest
    fun tearDown() {
        if (this::dir.isInitialized) dir.toFile().deleteRecursively()
    }

    /** The staged partial of the current download, in bytes (0: none yet). */
    private fun stagedBytes(): Long =
        runCatching {
            Files.size(destination.resolveSibling(destination.fileName.toString() + ResumableStaging.PARTIAL_SUFFIX))
        }.getOrDefault(0L)

    private val reset = StagedReset { stagedBytes() }

    @OptIn(DelicateCoroutinesApi::class)
    private fun brokenBody(
        bytes: ByteArray,
        upTo: Int,
    ): ByteReadChannel =
        GlobalScope
            .writer(autoFlush = true) {
                reset.sendUntilStaged(upTo) { from, to -> channel.writeFully(bytes, from, to) }
                channel.cancel(IOException("connection reset"))
            }.channel

    private fun MockRequestHandleScope.fullBody(bytes: ByteArray) =
        respond(
            bytes,
            HttpStatusCode.OK,
            headersOf(HttpHeaders.ContentType to listOf("application/octet-stream"), HttpHeaders.ContentLength to listOf(bytes.size.toString())),
        )

    private fun MockRequestHandleScope.rangedBody(
        bytes: ByteArray,
        from: Int,
        totalOverride: Int = bytes.size,
    ) = respond(
        bytes.copyOfRange(from, bytes.size),
        HttpStatusCode.PartialContent,
        headersOf(
            HttpHeaders.ContentType to listOf("application/octet-stream"),
            HttpHeaders.ContentLength to listOf((bytes.size - from).toString()),
            HttpHeaders.ContentRange to listOf("bytes $from-${bytes.size - 1}/$totalOverride"),
        ),
    )

    private fun MockRequestHandleScope.default(
        n: Int,
        range: String?,
    ): HttpResponseData {
        if (n == 0) {
            return respond(
                brokenBody(content, BREAK_AT),
                HttpStatusCode.OK,
                headersOf(HttpHeaders.ContentType to listOf("application/octet-stream"), HttpHeaders.ContentLength to listOf(content.size.toString())),
            )
        }
        val from = range?.removePrefix("bytes=")?.removeSuffix("-")?.toInt()
        return if (from == null) fullBody(content) else rangedBody(content, from)
    }

    private fun itemJson(): String =
        """{"id":"$itemId","name":"f.bin","size":${content.size},"eTag":"$eTag","@microsoft.graph.downloadUrl":"$cdnUrl",""" +
            """"file":{"hashes":{"quickXorHash":"${QuickXorHash.of(content.inputStream())}"}}}"""

    private fun newService(): GraphApiService {
        dir = TestScratch.directory("od-resume")
        destination = dir.resolve("f.bin")
        val engine =
            MockEngine { request: HttpRequestData ->
                if (request.url.toString() == cdnUrl) {
                    reset.check()
                    val n = contentRequests.size
                    val range = request.headers[HttpHeaders.Range]
                    contentRequests += range
                    this.onContent(n, range)
                } else {
                    respond(itemJson(), HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            }
        return GraphApiService(config = OneDriveConfig(), httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
    }

    private fun folder(): List<String> = Files.list(dir).use { s -> s.map { it.fileName.toString() }.sorted().toList() }

    @Test
    fun `a broken download resumes from the staged prefix with a Range request and yields identical bytes`() =
        runTest {
            val service = newService()

            val bytes = service.downloadFile(itemId, destination)

            assertEquals(content.size.toLong(), bytes)
            assertContentEquals(content, Files.readAllBytes(destination))
            assertEquals(2, contentRequests.size, "one broken attempt and one resume: $contentRequests")
            assertNull(contentRequests[0])
            val resumeFrom = contentRequests[1]!!.removePrefix("bytes=").removeSuffix("-").toInt()
            assertTrue(resumeFrom in 1..BREAK_AT, "the retry asks for the rest after the bytes that arrived, from $resumeFrom: ${contentRequests[1]}")
            assertTrue(contentRequests[1]!!.endsWith("-"), "an open-ended range: ${contentRequests[1]}")
            assertEquals(listOf("f.bin"), folder(), "no partial or record is left behind")
            service.close()
        }

    /**
     * A ranged body that makes the staging's lock felt on any OS (gkrost/unidrive-cli#1088): it waits until the staging
     * holds the partial (a second lock attempt from this JVM is refused), then takes the read permission off the file
     * where the OS has permissions. Windows' mandatory lock already refuses a by-path read; on POSIX the lock is advisory,
     * so this is what makes a read through a second handle fail there too. The staging's own open channel keeps reading.
     */
    @OptIn(DelicateCoroutinesApi::class)
    private fun MockRequestHandleScope.rangedBodyOnceLocked(
        bytes: ByteArray,
        from: Int,
    ): HttpResponseData {
        val partial = dir.resolve("f.bin.part.unidrive-tmp")
        val body =
            GlobalScope
                .writer(autoFlush = true) {
                    val deadline = System.currentTimeMillis() + 45_000
                    while (!stagingHolds(partial)) {
                        if (System.currentTimeMillis() > deadline) throw IOException("the staging never took the partial")
                        delay(10)
                    }
                    if (posixPermissions) Files.setPosixFilePermissions(partial, setOf(PosixFilePermission.OWNER_WRITE))
                    channel.writeFully(bytes, from, bytes.size)
                }.channel
        return respond(
            body,
            HttpStatusCode.PartialContent,
            headersOf(
                HttpHeaders.ContentType to listOf("application/octet-stream"),
                HttpHeaders.ContentLength to listOf((bytes.size - from).toString()),
                HttpHeaders.ContentRange to listOf("bytes $from-${bytes.size - 1}/${bytes.size}"),
            ),
        )
    }

    // A lock this JVM already holds on the file makes a second attempt throw: that is how the test sees the staging.
    private fun stagingHolds(partial: Path): Boolean =
        try {
            FileChannel.open(partial, StandardOpenOption.WRITE).use { channel -> channel.tryLock()?.release() }
            false
        } catch (_: OverlappingFileLockException) {
            true
        } catch (_: NoSuchFileException) {
            false
        }

    private val posixPermissions get() = "posix" in FileSystems.getDefault().supportedFileAttributeViews()

    @Test
    fun `a resumed download hashes through the staging's own channel, with the file closed to any other handle`() =
        runTest {
            // Permissions do not apply to root: the second-handle read would succeed and prove nothing.
            if (posixPermissions) assumeTrue("permissions do not apply to root", System.getProperty("user.name") != "root")
            onContent = { n, range ->
                if (n == 0) {
                    default(0, range)
                } else {
                    // A request without a Range here means the broken body staged nothing, and the resume this test
                    // exists for never happened (a lapsed premise, not the contract); fail naming that, not with NPE.
                    val from = requireNotNull(range) { "the resume asked without a Range: the broken body staged nothing" }
                        .removePrefix("bytes=").removeSuffix("-").toInt()
                    rangedBodyOnceLocked(content, from)
                }
            }
            val service = newService()

            val bytes = service.downloadFile(itemId, destination)

            // The published file is the partial renamed, so it keeps the closed permissions: open it again to read it here.
            if (posixPermissions) Files.setPosixFilePermissions(destination, setOf(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE))
            assertEquals(content.size.toLong(), bytes)
            assertContentEquals(content, Files.readAllBytes(destination), "the resumed result is whole and checked, not restarted from zero")
            assertEquals(2, contentRequests.size, "one broken attempt and one resume; a failed check would have restarted from zero: $contentRequests")
            service.close()
        }

    @Test
    fun `a changed remote version discards the staged prefix and restarts from zero`() =
        runTest {
            // First call: the body breaks, and the retry (a ranged GET) fails with a 500, so the call ends with the partial kept.
            onContent = { n, range ->
                when (n) {
                    0 -> default(0, range)
                    else -> respond("{}", HttpStatusCode.InternalServerError, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            }
            val service = newService()
            assertFailsWith<Exception> { service.downloadFile(itemId, destination) }
            assertTrue(folder().any { it.endsWith(".part.unidrive-tmp") }, "the prefix is kept for the next call: ${folder()}")

            // The file was replaced in the meantime: same size, other bytes, other etag.
            content = contentB
            eTag = "etag-B"
            contentRequests.clear()
            onContent = { n, range -> default(n + 1, range) }

            service.downloadFile(itemId, destination)

            assertEquals(listOf<String?>(null), contentRequests, "a prefix of the old version is not continued: no Range")
            assertContentEquals(contentB, Files.readAllBytes(destination), "no byte of the old version is in the result")
            assertEquals(listOf("f.bin"), folder())
            service.close()
        }

    @Test
    fun `a server that answers 200 to a Range request restarts from zero, without appending`() =
        runTest {
            onContent = { n, range -> if (n == 0) default(0, range) else fullBody(content) }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertEquals(2, contentRequests.size)
            assertTrue(contentRequests[1]!!.startsWith("bytes="), "the retry did ask with Range: $contentRequests")
            assertContentEquals(content, Files.readAllBytes(destination), "the whole body replaced the prefix; appending would have doubled its start")
            assertEquals(content.size.toLong(), Files.size(destination))
            service.close()
        }

    @Test
    fun `a 206 for another range is not used and the object is asked for again without Range`() =
        runTest {
            onContent = { n, range ->
                when (n) {
                    0 -> default(0, range)
                    1 -> rangedBody(content, from = 0) // answers bytes 0-3999/4000 to a request for bytes=N-
                    else -> fullBody(content)
                }
            }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertEquals(3, contentRequests.size, "$contentRequests")
            assertNull(contentRequests[2], "after an unusable answer the next request carries no Range")
            assertContentEquals(content, Files.readAllBytes(destination))
            service.close()
        }

    @Test
    fun `whole_object_retry_after_refused_range_is_bounded`() =
        runTest {
            // Every content request is answered with a 206 whose Content-Range is not the object's: the retry without Range too.
            onContent = { _, _ -> rangedBody(content, from = 0, totalOverride = content.size + 1) }
            val service = newService()

            assertFailsWith<PermanentDownloadFailureException> { service.downloadFile(itemId, destination) }

            assertTrue(contentRequests.size <= 2, "one refused answer and one whole-object retry, no more: $contentRequests")
            service.close()
        }

    @Test
    fun `destination_survives_when_whole_object_retry_also_returns_unusable_range`() =
        runTest {
            val previous = ByteArray(123) { 9 }
            onContent = { _, _ -> rangedBody(content, from = 0, totalOverride = content.size + 1) }
            val service = newService()
            Files.write(destination, previous)

            assertFailsWith<PermanentDownloadFailureException> { service.downloadFile(itemId, destination) }

            assertContentEquals(previous, Files.readAllBytes(destination), "the existing destination is not replaced by a failed download")
            assertEquals(listOf("f.bin"), folder(), "the normal partial cleanup leaves no partial or record behind")
            service.close()
        }

    @Test
    fun `a 416 to a Range request drops the prefix and the same call completes from zero`() =
        runTest {
            onContent = { n, range ->
                if (n == 1) respond("", HttpStatusCode.RequestedRangeNotSatisfiable) else default(n, range)
            }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertEquals(3, contentRequests.size, "$contentRequests")
            assertTrue(contentRequests[1]!!.startsWith("bytes="))
            assertNull(contentRequests[2], "after the 416 the next request carries no Range")
            assertContentEquals(content, Files.readAllBytes(destination))
            assertEquals(listOf("f.bin"), folder())
            service.close()
        }

    @Test
    fun `the whole-file hash check still rejects a corrupted prefix`() =
        runTest {
            // The kept prefix is damaged on disk between the broken attempt and the resume. The server's rest is right.
            val service = newService()
            onContent = { n, range ->
                if (n == 1) {
                    val partial = dir.resolve("f.bin.part.unidrive-tmp")
                    val bytes = Files.readAllBytes(partial)
                    bytes[0] = (bytes[0] + 1).toByte()
                    Files.write(partial, bytes)
                }
                // From the second ranged request on the server fails, so only a from-zero retry could have saved the call.
                if (n >= 2) respond("{}", HttpStatusCode.InternalServerError, headersOf(HttpHeaders.ContentType, "application/json")) else default(n, range)
            }

            assertFailsWith<Exception> { service.downloadFile(itemId, destination) }
            reset.check()

            assertFalse(Files.exists(destination), "a result that fails the hash is never published")
            assertEquals(3, contentRequests.size, "$contentRequests")
            assertTrue(contentRequests[1]!!.startsWith("bytes="))
            assertNull(contentRequests[2], "after the rejected resume the retry starts from zero, not from the corrupt prefix")
            assertFalse(folder().any { it.endsWith(".part.unidrive-tmp") }, "the corrupt prefix is gone: ${folder()}")
            service.close()
        }

    private companion object {
        const val BREAK_AT = 1_500
    }
}
