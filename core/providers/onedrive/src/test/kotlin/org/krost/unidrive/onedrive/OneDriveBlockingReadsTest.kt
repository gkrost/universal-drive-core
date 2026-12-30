package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import jdk.jfr.Recording
import jdk.jfr.consumer.RecordingFile
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.http.ResumableStaging
import org.krost.unidrive.http.ResumeIdentity
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1713: `unidrive sync` runs its transfers on one thread, so reading or forcing a whole file on the caller's
 * thread stops every other transfer. JFR's file events name the thread of each read and force.
 */
class OneDriveBlockingReadsTest {
    private val dir: Path = TestScratch.directory("od-blocking")
    private val content = ByteArray(300_001) { ((it * 7 + it / 13) % 251).toByte() }
    private val hash = QuickXorHash.of(content.inputStream())

    @AfterTest
    fun cleanUp() {
        dir.toFile().deleteRecursively()
    }

    private data class FileCall(val event: String, val thread: Long)

    /** Every read and force of [file] while [block] ran, with the thread that made it. */
    private fun callsOn(file: Path, block: () -> Unit): List<FileCall> =
        Recording().use { recording ->
            for (event in listOf("jdk.FileRead", "jdk.FileForce")) recording.enable(event).withThreshold(Duration.ZERO)
            recording.start()
            block()
            recording.stop()
            val out = dir.resolve("calls.jfr")
            recording.dump(out)
            RecordingFile.readAllEvents(out)
                .filter { it.getString("path") == file.toString() }
                .map { FileCall(it.eventType.name, it.thread?.javaThreadId ?: -1L) }
        }

    private fun assertOffCaller(calls: List<FileCall>, event: String) {
        val threads = calls.filter { it.event == event }.map { it.thread }
        assertTrue(threads.isNotEmpty(), "setup: JFR saw the $event of the file: $calls")
        assertEquals(0, threads.count { it == Thread.currentThread().threadId() }, "$event on the caller's thread, of ${threads.size}")
    }

    private fun provider(engine: MockEngine) =
        OneDriveProvider(graphApi = GraphApiService(config = OneDriveConfig(), httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" }))

    private val json = headersOf(HttpHeaders.ContentType, "application/json")

    @Test
    fun `a resumed download hashes its prefix and forces the file off the caller's thread`() {
        val destination = dir.resolve("f.bin")
        val kept = 200_000
        ResumableStaging.open(destination, ResumeIdentity("item-1", "etag=etag-A|quickXor=$hash", content.size.toLong()))!!.use {
            it.write(content, 0, kept)
        }
        val cdn = "https://fake-cdn.sharepoint.com/dl/item-1"
        val ranges = mutableListOf<String?>()
        val engine =
            MockEngine { request ->
                if (request.url.toString() == cdn) {
                    ranges += request.headers[HttpHeaders.Range]
                    respond(
                        content.copyOfRange(kept, content.size),
                        HttpStatusCode.PartialContent,
                        headersOf(
                            HttpHeaders.ContentType to listOf("application/octet-stream"),
                            HttpHeaders.ContentLength to listOf((content.size - kept).toString()),
                            HttpHeaders.ContentRange to listOf("bytes $kept-${content.size - 1}/${content.size}"),
                        ),
                    )
                } else {
                    respond(
                        """{"id":"item-1","name":"f.bin","size":${content.size},"eTag":"etag-A","@microsoft.graph.downloadUrl":"$cdn",""" +
                            """"file":{"hashes":{"quickXorHash":"$hash"}}}""",
                        HttpStatusCode.OK,
                        json,
                    )
                }
            }
        val provider = provider(engine)

        val calls =
            callsOn(dir.resolve("f.bin" + ResumableStaging.PARTIAL_SUFFIX)) {
                runBlocking { provider.downloadById("item-1", "/f.bin", destination) }
            }
        provider.close()

        assertEquals(listOf<String?>("bytes=$kept-"), ranges, "setup: the download resumed")
        assertContentEquals(content, Files.readAllBytes(destination))
        assertOffCaller(calls, "jdk.FileRead")
        assertOffCaller(calls, "jdk.FileForce")
    }

    @Test
    fun `a name collision hashes the local file off the caller's thread`() {
        val local = dir.resolve("report.txt").also { Files.write(it, content) }
        val existing =
            """{"id":"existing-id","name":"report.txt","size":${content.size},"file":{"mimeType":"text/plain",""" +
                """"hashes":{"quickXorHash":"$hash"}},"parentReference":{"path":"/drive/root:"}}"""
        val engine =
            MockEngine { request ->
                val path = request.url.encodedPath
                when {
                    request.method == HttpMethod.Put ->
                        respond("""{"error":{"code":"nameAlreadyExists","message":"name exists"}}""", HttpStatusCode.Conflict, json)
                    path.endsWith("/children") -> respond("""{"value":[$existing]}""", HttpStatusCode.OK, json)
                    path.endsWith("root:/report.txt") -> respond(existing, HttpStatusCode.OK, json)
                    else -> respond("{}", HttpStatusCode.OK, json)
                }
            }
        val provider = provider(engine)
        var adopted: String? = null

        val calls = callsOn(local) { runBlocking { adopted = provider.upload(local, "/report.txt", existingRemoteId = null).id } }
        provider.close()

        assertEquals("existing-id", adopted, "setup: the identical item was adopted, so the local file was hashed")
        assertOffCaller(calls, "jdk.FileRead")
    }
}
