package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.ktor.utils.io.cancel
import io.ktor.utils.io.writeFully
import io.ktor.utils.io.writer
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.http.DownloadRates
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.http.SlowStreamPolicy
import org.krost.unidrive.http.SlowStreams
import org.krost.unidrive.http.StreamGauge
import org.krost.unidrive.testing.TestScratch
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.Properties
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * #1415 R2: a download body counts as an open stream of the profile from its start until it ends, however it ends; a
 * count left behind would make every later stream look shared and lower the floor for good. The re-dial's own end is tested
 * with it; here a body ends in failure: cut off on the plain staged path, cut off on the resumable path, and a resumed body
 * whose bytes fail the quickXorHash. The key is off but in the cancel test, which arms it to watch its clock: every body is
 * measured (for the history) whether or not it may be re-dialled.
 */
class OneDriveSlowStreamReleaseTest {
    private val itemId = "item-release"
    private val cdnUrl = "https://fake-cdn.sharepoint.com/dl/item-release"
    private val content = ByteArray(64 * 1024) { ((it * 7 + it / 13) % 251).toByte() }

    private val contentRequests = CopyOnWriteArrayList<String?>() // the Range header of each content GET (null: none)
    private val gauges = CopyOnWriteArrayList<StreamGauge>() // every body's gauge, in order
    private lateinit var dir: Path
    private lateinit var destination: Path

    // True: the item names a version (etag, quickXorHash), so its download keeps a partial and resumes; false: the plain staged path.
    private var resumable = true
    private var onContent: suspend MockRequestHandleScope.(n: Int, from: Int) -> HttpResponseData = { _, from -> whole(from) }

    @AfterTest
    fun tearDown() {
        if (this::dir.isInitialized) dir.toFile().deleteRecursively()
    }

    private fun headers(from: Int) =
        headersOf(
            *listOfNotNull(
                HttpHeaders.ContentType to listOf("application/octet-stream"),
                HttpHeaders.ContentLength to listOf((content.size - from).toString()),
                (HttpHeaders.ContentRange to listOf("bytes $from-${content.size - 1}/${content.size}")).takeIf { from > 0 },
            ).toTypedArray(),
        )

    private fun status(from: Int) = if (from > 0) HttpStatusCode.PartialContent else HttpStatusCode.OK

    private val sidecar: Path get() = destination.resolveSibling(destination.fileName.toString() + ResumableStaging.SIDECAR_SUFFIX)

    private fun recordedBytes(): Long? =
        runCatching { Properties().apply { Files.newBufferedReader(sidecar).use { load(it) } }.getProperty("bytes")?.toLong() }.getOrNull()

    private fun MockRequestHandleScope.whole(
        from: Int,
        bytes: ByteArray = content,
    ) = respond(bytes.copyOfRange(from, bytes.size), status(from), headers(from))

    /** 8 KiB of the body, then a reset once this body's gauge is there (and, on the resumable path, has counted them). */
    @OptIn(DelicateCoroutinesApi::class)
    private fun MockRequestHandleScope.cutOff(from: Int): HttpResponseData {
        val before = gauges.size
        val body =
            GlobalScope
                .writer(autoFlush = true) {
                    channel.writeFully(content, from, from + CUT_AFTER)
                    val deadline = System.currentTimeMillis() + 30_000
                    while (System.currentTimeMillis() < deadline) {
                        val gauge = gauges.getOrNull(before)
                        if (gauge != null && (!resumable || gauge.bytes > 0L)) break
                        delay(5)
                    }
                    delay(20)
                    channel.cancel(IOException("connection reset"))
                }.channel
        return respond(body, status(from), headers(from))
    }

    /** 8 KiB of the body, then nothing more until [scope] ends. */
    private fun MockRequestHandleScope.stall(
        from: Int,
        scope: CoroutineScope,
    ): HttpResponseData {
        val body =
            scope
                .writer(autoFlush = true) {
                    channel.writeFully(content, from, from + CUT_AFTER)
                    awaitCancellation()
                }.channel
        return respond(body, status(from), headers(from))
    }

    private fun itemJson(): String {
        val version = if (resumable) """"eTag":"etag-A","file":{"hashes":{"quickXorHash":"${QuickXorHash.of(content.inputStream())}"}},""" else ""
        return """{"id":"$itemId","name":"f.bin","size":${content.size},$version"@microsoft.graph.downloadUrl":"$cdnUrl"}"""
    }

    private fun newService(slowStreams: SlowStreams? = null): GraphApiService {
        dir = TestScratch.directory("od-slow-release")
        destination = dir.resolve("f.bin")
        val engine =
            MockEngine { request ->
                if (request.url.toString() == cdnUrl) {
                    val n = contentRequests.size
                    val range = request.headers[HttpHeaders.Range]
                    contentRequests += range
                    this.onContent(n, range?.removePrefix("bytes=")?.removeSuffix("-")?.toInt() ?: 0)
                } else {
                    respond(itemJson(), HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/json"))
                }
            }
        val config = OneDriveConfig(tokenPath = dir.resolve("token"))
        return GraphApiService(config = config, httpClient = HttpClient(engine), slowStreams = slowStreams, tokenProvider = { _, _ -> "test-token" }).also { service ->
            service.onSlowStreamGauge = { _, gauge -> gauges += gauge }
        }
    }

    @Test
    fun `a body cut off on the plain staged path no longer counts as open`() =
        runTest(timeout = 60.seconds) {
            resumable = false
            onContent = { n, from -> if (n == 0) cutOff(from) else whole(from) }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertContentEquals(content, Files.readAllBytes(destination))
            assertEquals(listOf<String?>(null, null), contentRequests.toList(), "the plain path: no partial, so the retry asks from zero")
            assertEquals(2, gauges.size, "both bodies were measured")
            assertEquals(0, service.slowStreams.openStreams, "the cut-off body closed its count")
            service.close()
        }

    @Test
    fun `a body cut off on the resumable path no longer counts as open`() =
        runTest(timeout = 60.seconds) {
            onContent = { n, from -> if (n == 0) cutOff(from) else whole(from) }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertContentEquals(content, Files.readAllBytes(destination))
            assertEquals(2, contentRequests.size, "$contentRequests")
            assertNull(contentRequests[0])
            assertTrue(contentRequests[1]!!.startsWith("bytes="), "the resumable path: the retry continues the partial: $contentRequests")
            assertEquals(2, gauges.size)
            assertEquals(0, service.slowStreams.openStreams, "the cut-off body closed its count")
            service.close()
        }

    @Test
    fun `a resumed body that fails the hash no longer counts as open`() =
        runTest(timeout = 60.seconds) {
            val wrong = content.copyOf().also { bytes -> for (i in bytes.indices) bytes[i] = (bytes[i] + 1).toByte() }
            onContent = { n, from ->
                when (n) {
                    0 -> cutOff(from)
                    1 -> whole(from, wrong) // the rest of another version: the whole-file quickXorHash refuses it
                    else -> whole(from)
                }
            }
            val service = newService()

            service.downloadFile(itemId, destination)

            assertContentEquals(content, Files.readAllBytes(destination), "the refused result was not published")
            assertEquals(3, contentRequests.size, "cut off, resumed and refused, from zero: $contentRequests")
            assertTrue(contentRequests[1]!!.startsWith("bytes="))
            assertNull(contentRequests[2], "after the refused hash the retry starts from zero")
            assertEquals(3, gauges.size)
            assertEquals(0, service.slowStreams.openStreams, "neither the cut-off body nor the refused one left a count")
            service.close()
        }

    @Test
    fun `a download cancelled while its body is under way no longer counts as open`() =
        runTest(timeout = 60.seconds) {
            onContent = { n, from -> if (n == 0) stall(from, backgroundScope) else whole(from) }
            // Armed, a gauge reads its clock after each chunk it counts: the clock says when the 8 KiB are in.
            // It never moves, so the gauge never ends the stream.
            val counted = CompletableDeferred<Unit>()
            val policy = SlowStreamPolicy(enabled = true, minObjectBytes = 0L, minHistory = 1)
            val streams =
                SlowStreams(policy, DownloadRates().apply { record(1.0) }) {
                    if ((gauges.getOrNull(0)?.bytes ?: 0L) >= CUT_AFTER) counted.complete(Unit)
                    0L
                }
            val service = newService(streams)
            val download = launch(Dispatchers.IO) { service.downloadFile(itemId, destination) }
            counted.await()

            download.cancelAndJoin()

            assertEquals(0, service.slowStreams.openStreams, "the cancelled body closed its count")
            assertEquals(CUT_AFTER.toLong(), recordedBytes(), "and what had arrived is a recorded prefix for the next attempt")
            service.close()
        }

    private companion object {
        const val CUT_AFTER = 8 * 1024
    }
}
