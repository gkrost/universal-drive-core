package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonPrimitive
import org.krost.unidrive.http.HttpRetryBudget
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1385: the mount deletes a new file while its upload runs. The client cancels the upload (the worker's
 * coroutine is cancelled, which keeps the session for a resume) and then unlinks the never-uploaded row. On OneDrive Personal the
 * `fail` session had created an empty item at the name (#69), so without this the cloud keeps an empty file no row names and its
 * folder refuses rmdir. [OneDriveProvider.abandonNewUpload] cancels the session and removes that item, and only that item.
 *
 * Invariants, one test each:
 * 1. the stored session of the given-up upload is cancelled on the server and forgotten;
 * 2. the empty item the session reserved, still there after the cancel, is deleted by id under its eTag;
 * 3. an empty item of another id at the name (someone's file) is never deleted;
 * 4. the reserved item once it holds bytes (the upload's own final chunk landed, or another client wrote into it) is never deleted;
 * 5. the reserved item that changed between the lookup and the delete (412) stays, and the abandon does not fail;
 * 6. a transient failure of the lookup is thrown (the engine keeps the row and asks again), a terminal one is not;
 * 7. a path with no session and no reservation costs no request;
 * 8. an empty item created before the session (by the server's clock) may predate it and is never deleted; a reservation of an
 *    older build, which recorded no clock, deletes no item either;
 * 9. the session's record stays until the server acknowledged its cancel (a 404 counts), so a failed cancel can be asked again;
 * 10. the session of a file landed under its server name (a similar name) is found under that name too;
 * 11. an item whose answer names no size or a blank eTag is never deleted: nothing proves it empty, or guards the delete.
 */
class OneDriveAbandonedUploadTest {
    private val size = 5 * 1024 * 1024
    private val stubETag = "\"stub-etag,1\""
    private val sessionDate = "Mon, 14 Dec 2026 08:00:00 GMT"
    private lateinit var tokenDir: Path

    @BeforeTest
    fun setUp() {
        tokenDir = TestScratch.directory("ud-abandon")
    }

    @AfterTest
    fun tearDown() {
        Files.walk(tokenDir).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }

    private fun json() = headersOf(HttpHeaders.ContentType, "application/json")

    // The drive: [itemAtName] is what sits at /big.bin (id to size; null: nothing). A `fail` session create on a free name
    // reserves the empty `stub-id`. A chunk PUT is cancelled (the worker was cancelled mid-upload). [cancelRemovesStub]: the
    // DELETE of the session removes the empty item, as measured on Personal (#69); else the session had expired (404) and the
    // item stays. [cancelFails]: the cancel answers 500. [itemCreated]: the item's createdDateTime, after the session's Date.
    private inner class Drive {
        var itemAtName: Pair<String, Long>? = null
        var cancelRemovesStub = true
        var cancelFails = false
        var namesSize = true
        var eTag = stubETag
        var itemCreated = "2026-12-14T08:00:00.300Z"
        var lookupFailure: Throwable? = null
        var itemDeleteFailure: Throwable? = null
        var lookupStatus: HttpStatusCode? = null
        var itemDeleteStatus: HttpStatusCode? = null
        val requests = mutableListOf<String>()
        val itemDeleteIfMatch = mutableListOf<String?>()

        fun engine() =
            MockEngine { request ->
                val url = request.url.toString()
                val path = request.url.encodedPath
                requests += "${request.method.value} ${if (url.startsWith("https://upload.example/")) "upload-url" else path.substringAfter("/drive/")}"
                when {
                    request.method == HttpMethod.Post && path.endsWith("/createUploadSession") -> {
                        if (itemAtName == null) itemAtName = "stub-id" to 0L
                        respond(
                            """{"uploadUrl":"https://upload.example/s","expirationDateTime":"2030-01-01T00:00:00Z"}""",
                            HttpStatusCode.OK,
                            headersOf(HttpHeaders.ContentType to listOf("application/json"), HttpHeaders.Date to listOf(sessionDate)),
                        )
                    }
                    request.method == HttpMethod.Put && url.startsWith("https://upload.example/") ->
                        throw CancellationException("the upload worker was cancelled")
                    request.method == HttpMethod.Delete && url.startsWith("https://upload.example/") ->
                        when {
                            cancelFails -> respond("{}", HttpStatusCode.InternalServerError, json())
                            cancelRemovesStub -> {
                                if (itemAtName?.let { it.first == "stub-id" && it.second == 0L } == true) itemAtName = null
                                respond("", HttpStatusCode.NoContent)
                            }
                            else -> respond("""{"error":{"code":"itemNotFound","message":"session gone"}}""", HttpStatusCode.NotFound, json())
                        }
                    request.method == HttpMethod.Get && path.endsWith("root:/big.bin") -> {
                        lookupFailure?.let { throw it }
                        lookupStatus?.let { return@MockEngine respond("""{"error":{"code":"x","message":"x"}}""", it, json()) }
                        val (id, itemSize) = itemAtName ?: return@MockEngine respond(
                            """{"error":{"code":"itemNotFound","message":"none"}}""",
                            HttpStatusCode.NotFound,
                            json(),
                        )
                        respond(
                            """{"id":"$id","name":"big.bin",${if (namesSize) "\"size\":$itemSize," else ""}"eTag":${JsonPrimitive(eTag)},"createdDateTime":"$itemCreated",
                               "file":{"mimeType":"application/octet-stream"},"parentReference":{"path":"/drive/root:"}}""",
                            HttpStatusCode.OK,
                            json(),
                        )
                    }
                    request.method == HttpMethod.Delete && path.contains("/items/") -> {
                        itemDeleteIfMatch += request.headers[HttpHeaders.IfMatch]
                        itemDeleteFailure?.let { throw it }
                        itemDeleteStatus?.let { return@MockEngine respond("""{"error":{"code":"x","message":"x"}}""", it, json()) }
                        if (itemAtName?.first == path.substringAfterLast('/')) itemAtName = null
                        respond("", HttpStatusCode.NoContent)
                    }
                    else -> respond("{}", HttpStatusCode.OK, json())
                }
            }
    }

    private fun providerFor(
        drive: Drive,
        budget: HttpRetryBudget = HttpRetryBudget(maxConcurrency = 8),
    ) = OneDriveProvider(
        graphApi =
            GraphApiService(
                config = OneDriveConfig(tokenPath = tokenDir),
                throttleBudget = budget,
                httpClient = HttpClient(drive.engine()),
                tokenProvider = { _, _ -> "test-token" },
            ),
    )

    // The mount's upload of a new file is cancelled after its session reserved the stub: the session stays stored for a resume.
    private suspend fun cancelledUpload(drive: Drive) {
        val local = TestScratch.file("ud-abandon", ".bin").also { Files.write(it, ByteArray(size) { 7 }) }
        val provider = providerFor(drive)
        try {
            assertFailsWith<CancellationException> { provider.upload(local, "/big.bin", existingRemoteId = null) }
        } finally {
            provider.close()
            Files.deleteIfExists(local)
        }
        assertNotNull(UploadSessionStore(tokenDir).getSession("/big.bin"), "a cancelled upload keeps its session for a resume")
        assertTrue(UploadReservationStore(tokenDir).holds("/big.bin", "stub-id"), "the session's empty item is recorded")
        drive.requests.clear()
    }

    private suspend fun abandon(
        drive: Drive,
        budget: HttpRetryBudget = HttpRetryBudget(maxConcurrency = 8),
    ) {
        val provider = providerFor(drive, budget)
        try {
            provider.abandonNewUpload("/big.bin")
        } finally {
            provider.close()
        }
    }

    @Test
    fun `abandoning a cancelled new upload cancels its session on the server and forgets it`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)

            abandon(drive)

            assertTrue("DELETE upload-url" in drive.requests, "the session is cancelled on the server: ${drive.requests}")
            assertNull(UploadSessionStore(tokenDir).getSession("/big.bin"), "the session is forgotten: no later upload resumes it")
            assertNull(drive.itemAtName, "the cancel removed the session's empty item")
            assertFalse(UploadReservationStore(tokenDir).holds("/big.bin", "stub-id"), "the reservation goes once its item is gone (404)")
        }

    @Test
    fun `abandoning a new upload whose cancel left the placeholder deletes the reserved empty item under its eTag`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false

            abandon(drive)

            assertNull(drive.itemAtName, "the session's empty item is gone: ${drive.requests}")
            assertEquals(listOf<String?>(stubETag), drive.itemDeleteIfMatch, "the delete is guarded by the eTag of the empty item it saw")
            assertFalse(UploadReservationStore(tokenDir).holds("/big.bin", "stub-id"), "the reservation goes with its item")
        }

    @Test
    fun `abandoning a new upload never deletes an empty item of another id at the name`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            // The stub went another way and someone created an empty file of the same name.
            drive.itemAtName = "other-id" to 0L

            abandon(drive)

            assertEquals("other-id" to 0L, drive.itemAtName, "someone's empty file stays")
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `abandoning a new upload never deletes its reserved item once it holds bytes`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            // The upload's final chunk landed after all, or another client wrote into the item: it is a file now.
            drive.itemAtName = "stub-id" to 1234L

            abandon(drive)

            assertEquals("stub-id" to 1234L, drive.itemAtName)
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `abandoning a new upload never deletes an item whose answer names no size`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            drive.itemAtName = "stub-id" to 1234L
            drive.namesSize = false

            abandon(drive)

            assertEquals("stub-id" to 1234L, drive.itemAtName)
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `abandoning a new upload never deletes its item under a blank eTag`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            drive.eTag = " "

            abandon(drive)

            assertEquals("stub-id" to 0L, drive.itemAtName)
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `abandoning a new upload keeps the reserved item when it changed after the lookup`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            drive.itemDeleteStatus = HttpStatusCode.PreconditionFailed

            abandon(drive) // does not throw: the item is someone's write now, and it stays

            assertEquals(listOf<String?>(stubETag), drive.itemDeleteIfMatch)
            assertEquals("stub-id" to 0L, drive.itemAtName)
        }

    @Test
    fun `a transient failure of the placeholder lookup fails the abandon so the row is kept`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            drive.lookupStatus = HttpStatusCode.InternalServerError

            assertFailsWith<GraphApiException> { abandon(drive) }
            assertTrue(drive.itemDeleteIfMatch.isEmpty())
            assertTrue(UploadReservationStore(tokenDir).holds("/big.bin", "stub-id"), "the reservation stays for the retry")
        }

    @Test
    fun `a terminal refusal of the placeholder delete is logged and does not fail the abandon`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            drive.itemDeleteStatus = HttpStatusCode.Forbidden

            abandon(drive) // a refusal that a retry cannot change must not make the file undeletable

            assertEquals("stub-id" to 0L, drive.itemAtName)
        }

    @Test
    fun `abandoning a path with no session and no reservation sends nothing`() =
        runTest {
            val drive = Drive().apply { itemAtName = "other-id" to 0L }

            abandon(drive)

            assertTrue(drive.requests.isEmpty(), "no request: ${drive.requests}")
            assertEquals("other-id" to 0L, drive.itemAtName)
        }

    @Test
    fun `an empty item created before the session is never deleted as its placeholder`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false
            // Recorded by id after the create, but the drive dates it before the session: someone's file the create let through.
            drive.itemCreated = "2026-12-14T07:59:59Z"

            abandon(drive)

            assertEquals("stub-id" to 0L, drive.itemAtName, "an item that may predate the session stays")
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `a reservation without the server's clock deletes no item`() =
        runTest {
            val drive = Drive().apply { itemAtName = "stub-id" to 0L }
            UploadReservationStore(tokenDir).record("/big.bin", "stub-id") // an older build recorded no clock

            abandon(drive)

            assertEquals("stub-id" to 0L, drive.itemAtName)
            assertTrue(drive.itemDeleteIfMatch.isEmpty(), "no item delete was sent: ${drive.requests}")
        }

    @Test
    fun `a failed session cancel keeps its record and fails the abandon`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelFails = true

            assertFailsWith<GraphApiException> { abandon(drive) }
            assertNotNull(UploadSessionStore(tokenDir).getSession("/big.bin"), "the live session can be cancelled again")

            drive.cancelFails = false
            abandon(drive)
            assertNull(UploadSessionStore(tokenDir).getSession("/big.bin"), "acknowledged, the record goes")
            assertNull(drive.itemAtName)
        }

    @Test
    fun `a session the server no longer knows counts as cancelled`() =
        runTest {
            val drive = Drive()
            cancelledUpload(drive)
            drive.cancelRemovesStub = false // the cancel answers 404

            abandon(drive)

            assertNull(UploadSessionStore(tokenDir).getSession("/big.bin"))
        }

    @Test
    fun `a server error or a broken connection on the placeholder delete fails the abandon`() =
        runTest {
            for (failure in listOf<Throwable?>(null, java.io.IOException("connection reset"))) {
                val drive = Drive()
                cancelledUpload(drive)
                drive.cancelRemovesStub = false
                if (failure == null) drive.itemDeleteStatus = HttpStatusCode.InternalServerError else drive.itemDeleteFailure = failure

                assertFails("a transient delete failure is thrown ($failure)") { abandon(drive) }
                assertTrue(UploadReservationStore(tokenDir).holds("/big.bin", "stub-id"), "the reservation stays for the retry")
                tearDown()
                setUp()
            }
        }

    @Test
    fun `a timeout, a throttle or a broken connection on the placeholder lookup fails the abandon`() =
        runTest {
            for (failure in listOf<Any>(HttpStatusCode.RequestTimeout, HttpStatusCode.TooManyRequests, java.io.IOException("connection reset"))) {
                val drive = Drive()
                cancelledUpload(drive)
                drive.cancelRemovesStub = false
                if (failure is HttpStatusCode) drive.lookupStatus = failure else drive.lookupFailure = failure as Throwable

                // The throttle pauses are delays against the budget's clock: both on virtual time, so none passes for real.
                val budget = HttpRetryBudget(maxConcurrency = 8, clock = { currentTime })
                assertFails("a transient lookup failure is thrown ($failure)") { abandon(drive, budget) }
                if (failure == HttpStatusCode.TooManyRequests) {
                    assertEquals(6, drive.requests.count { it == "GET root:/big.bin" }, "the throttled lookup ran the whole retry path: ${drive.requests}")
                }
                assertTrue(drive.itemDeleteIfMatch.isEmpty())
                tearDown()
                setUp()
            }
        }

    @Test
    fun `the session of a file landed under its server name is cancelled too`() =
        runTest {
            val drive = Drive()
            val serverPath = "/" + OneDriveServerNames.disambiguate("big.bin")
            UploadSessionStore(tokenDir).put(serverPath, "https://upload.example/s", java.time.Instant.parse("2030-01-01T00:00:00Z"), size.toLong(), 1L, null, "fail")

            abandon(drive)

            assertTrue("DELETE upload-url" in drive.requests, "the session under the server name is cancelled: ${drive.requests}")
            assertNull(UploadSessionStore(tokenDir).getSession(serverPath))
        }
}
