package org.krost.unidrive.onedrive

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.toByteArray
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.QuickXorHash
import org.krost.unidrive.http.UploadWatchdogLimits
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * #1161: an INFO or WARN line of the provider names a cloud path by its `LogPath` hash and an exception by its class; the path and
 * the message are on the DEBUG line beside it. Every path and every message here carries [SECRET], and [tearDown] fails when
 * a line above DEBUG shows it.
 */
class OneDriveLogLineTest {
    private lateinit var tmp: Path
    private val lines = ListAppender<ILoggingEvent>()
    private val logger = LoggerFactory.getLogger("org.krost.unidrive.onedrive") as Logger
    private val json = headersOf(HttpHeaders.ContentType, "application/json")
    private val content = "0123456789".toByteArray()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("onedrive-logline")
        lines.start()
        logger.addAppender(lines)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(lines)
        tmp.toFile().deleteRecursively()
        assertEquals(emptyList(), lines.list.filter { it.level.isGreaterOrEqual(Level.INFO) && SECRET in it.formattedMessage }.map { it.formattedMessage })
    }

    private fun texts(words: String, debug: Boolean) =
        lines.list.filter { words in it.formattedMessage && (it.level == Level.DEBUG) == debug }.map { it.formattedMessage }

    private fun assertHashed(words: String, path: String = PATH) {
        assertContains(texts(words, debug = false).firstOrNull() ?: error("no line '$words' in ${lines.list}"), LogPath.of(path))
        assertContains(texts(words, debug = true).firstOrNull() ?: error("no DEBUG line '$words'"), path)
    }

    private fun assertDetailAtDebug(words: String, shown: String = "IOException") {
        assertContains(texts(words, debug = false).firstOrNull() ?: error("no line '$words' in ${lines.list}"), shown)
        assertContains(texts(words, debug = true).firstOrNull() ?: error("no DEBUG line '$words'"), SECRET)
    }

    private fun config() = OneDriveConfig(tokenPath = tmp.resolve("token"))

    private fun graph(
        limits: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
        handler: suspend MockRequestHandleScope.(HttpRequestData) -> HttpResponseData,
    ) = GraphApiService(
        config = config(),
        uploadWatchdog = limits,
        httpClient = HttpClient(MockEngine { handler(it) }),
        tokenProvider = { _, _ -> "test-token" },
    )

    private suspend fun withProvider(api: GraphApiService, block: suspend (OneDriveProvider) -> Unit) {
        val provider = OneDriveProvider(config(), graphApi = api)
        try {
            block(provider)
        } finally {
            provider.close()
        }
    }

    private fun MockRequestHandleScope.ok(body: String) = respond(body, HttpStatusCode.OK, json)

    private fun MockRequestHandleScope.refused(status: HttpStatusCode, code: String = "itemNotFound") =
        respond("""{"error":{"code":"$code","message":"Name already exists"}}""", status, json)

    private fun item(size: Long = content.size.toLong(), hash: String? = QuickXorHash.of(content.inputStream())) =
        """{"id":"item-1","name":"$NAME","size":$size,"eTag":"e1","file":{"hashes":{${hash?.let { "\"quickXorHash\":\"$it\"" }.orEmpty()}}},"parentReference":{"path":"/drive/root:"}}"""

    private fun local(bytes: ByteArray = content): Path = TestScratch.file(tmp, "src", ".bin").also { Files.write(it, bytes) }

    // ── upload sessions ───────────────────────────────────────────────────────

    /** A chunked upload of [PATH] whose session is alive at byte 5, unless [probe] or [put] (by their number) say otherwise. */
    private suspend fun uploadLarge(
        stored: UploadSessionStore.StoredSession? = null,
        eTag: String? = null,
        limits: UploadWatchdogLimits = UploadWatchdogLimits.DEFAULT,
        probe: MockRequestHandleScope.(Int) -> HttpResponseData = { ok("""{"nextExpectedRanges":["5-"]}""") },
        put: suspend MockRequestHandleScope.(Int) -> HttpResponseData = { ok(item()) },
    ) {
        val file = local()
        stored?.let {
            UploadSessionStore(tmp.resolve("token")).put(
                PATH, it.uploadUrl, Instant.parse(it.expiresAt), it.localSize, Files.getLastModifiedTime(file).toMillis(), it.ifMatchETag, it.conflictBehavior,
            )
        }
        var probes = 0
        var puts = 0
        val service =
            graph(limits) { request ->
                val session = request.url.host == "upload.example"
                when {
                    session && request.method == HttpMethod.Get -> probe(probes++)
                    session && request.method == HttpMethod.Put -> put(puts++)
                    session -> respond("", HttpStatusCode.NoContent)
                    request.method == HttpMethod.Post -> ok("""{"uploadUrl":"https://upload.example/new","expirationDateTime":"2030-01-01T00:00:00Z"}""")
                    else -> ok(item())
                }
            }
        service.uploadLargeFile(file, PATH, conflictBehavior = "replace", ifMatchETag = eTag)
        service.close()
    }

    private fun stored(behavior: String = "replace", eTag: String? = null, size: Long = content.size.toLong()) =
        UploadSessionStore.StoredSession("https://upload.example/stored", Instant.now().plusSeconds(3600).toString(), size, 0, eTag, behavior)

    @Test
    fun `a session of another local revision and the fresh one after it`() =
        runTest {
            uploadLarge(stored(size = 11))

            assertHashed("was for a different local revision")
            assertHashed("Upload session created")
        }

    @Test
    fun `a session under another guard is left alone`() =
        runTest {
            uploadLarge(stored(eTag = "a"), eTag = "b")

            assertHashed("was created under a different If-Match guard")
        }

    @Test
    fun `a session of the same revision is resumed`() =
        runTest {
            uploadLarge(stored(behavior = "fail"), eTag = "b")

            assertHashed("resumes its session of")
            assertHashed("Upload session resumed")
        }

    @Test
    fun `a stored session the server no longer has`() =
        runTest {
            uploadLarge(stored(), probe = { refused(HttpStatusCode.NotFound) })

            assertHashed("is gone or unusable")
        }

    @Test
    fun `a status probe of a stored session that breaks off`() =
        runTest {
            uploadLarge(stored(), probe = { n -> if (n == 0) throw IOException("reset at $PATH") else ok("""{"nextExpectedRanges":["5-"]}""") })

            assertHashed("Upload session status probe for")
            assertDetailAtDebug("Upload session status probe for")
        }

    @Test
    fun `a session that is gone at its first chunk`() =
        runTest {
            uploadLarge(put = { n -> if (n == 0) refused(HttpStatusCode.NotFound) else ok(item()) })

            assertHashed("creating a fresh session and retrying once")
        }

    @Test
    fun `a session that holds every byte and returns no item`() =
        runTest {
            uploadLarge(stored(), probe = { ok("""{"nextExpectedRanges":[]}""") })

            assertHashed("the upload session returned no item")
        }

    @Test
    fun `a chunk and its status probe that break off`() =
        runTest {
            uploadLarge(
                probe = { throw IOException("probe of $PATH") },
                put = { n -> if (n == 0) throw IOException("chunk of $PATH") else ok(item()) },
            )

            assertDetailAtDebug("probing the session and sending the chunk again")
            assertDetailAtDebug("Upload session status probe at offset")
        }

    @Test
    fun `a chunk the upload watchdog cuts is named by its range`() =
        runTest {
            uploadLarge(
                limits = UploadWatchdogLimits(idleWindowMs = 300, responseWaitFloorMs = 300, tickMs = 20),
                probe = { ok("""{"nextExpectedRanges":["0-"]}""") },
                put = { n -> if (n == 0) awaitCancellation() else ok(item()) },
            )

            assertContains(texts("was cut by the upload watchdog", debug = false).single(), "Chunk upload 0-9 ")
        }

    // ── downloads and collisions ──────────────────────────────────────────────

    /** The first metadata GET by id is a 404 (the id drifted), the ones after it answer the item. */
    private fun driftedId(): GraphApiService {
        var byId = 0
        return graph { request ->
            when {
                request.url.encodedPath.endsWith("/content") -> respond(content, HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/octet-stream"))
                "/items/" in request.url.encodedPath && byId++ == 0 -> refused(HttpStatusCode.NotFound)
                else -> ok(item())
            }
        }
    }

    @Test
    fun `a download by an id that drifted`() =
        runTest {
            withProvider(driftedId()) { it.downloadById("item-1", PATH, tmp.resolve("dest")) }

            assertHashed("by id got 404")
        }

    @Test
    fun `a download by path whose item moved on`() =
        runTest {
            withProvider(driftedId()) { it.download(PATH, tmp.resolve("dest")) }

            assertHashed("got 404 (stale download URL or drifted remoteId)")
        }

    /** The name is taken by [existing]; only a `replace` of it goes through. */
    private suspend fun create(file: Path, existing: String) {
        val api =
            graph { request ->
                val path = request.url.encodedPath
                when {
                    request.method == HttpMethod.Put && request.url.host == "upload.example" -> ok(item(size = Files.size(file)))
                    request.method == HttpMethod.Get && path.endsWith("/children") -> ok("""{"value":[$existing]}""")
                    request.method == HttpMethod.Get -> ok(existing)
                    path.endsWith("/createUploadSession") && "replace" in request.body.toByteArray().decodeToString() ->
                        ok("""{"uploadUrl":"https://upload.example/new","expirationDateTime":"2030-01-01T00:00:00Z"}""")
                    else -> refused(HttpStatusCode.Conflict, "nameAlreadyExists")
                }
            }
        withProvider(api) { it.upload(file, PATH, existingRemoteId = null) }
    }

    @Test
    fun `a collision with the same bytes`() =
        runTest {
            create(local(), item())

            assertHashed("has the same size and quickXorHash")
        }

    @Test
    fun `a collision with the empty item of an earlier upload`() =
        runTest {
            UploadReservationStore(tmp.resolve("token")).record(PATH, "item-1")

            create(local(ByteArray(5 * 1024 * 1024)), item(size = 0, hash = null))

            assertHashed("is the empty item an earlier upload session")
        }

    @Test
    fun `a vault entry in a listing`() =
        runTest {
            withProvider(graph { ok("""{"value":[{"id":"v","name":"$SECRET vault","size":0}]}""") }) { it.listChildren("/") }

            assertHashed("Skipping Personal Vault entry", path = "$SECRET vault")
        }

    // ── exception messages ────────────────────────────────────────────────────

    @Test
    fun `a delta page that breaks off or does not parse`() =
        runTest {
            var calls = 0
            val service = graph { if (calls++ == 0) throw IOException("reset at $PATH") else ok("""{"value": $SECRET""") }

            assertFailsWith<kotlinx.serialization.SerializationException> { service.getDelta() }

            assertDetailAtDebug("Graph delta I/O failed")
            assertDetailAtDebug("Graph delta parse failed (attempt", shown = "Json")
            assertDetailAtDebug("Graph delta parse failed after", shown = "Json")
        }

    @Test
    fun `a download that answers HTML and then breaks off`() =
        runTest {
            var contents = 0
            val service =
                graph { request ->
                    when {
                        !request.url.encodedPath.endsWith("/content") -> ok(item())
                        contents++ == 0 -> respond("<html>$SECRET</html>", HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "text/html"))
                        else -> throw IOException("reset at $PATH")
                    }
                }

            assertFailsWith<IOException> { service.downloadFile("item-1", tmp.resolve("dest")) }

            assertDetailAtDebug("returned an HTML page", shown = "HtmlInsteadOfContentException")
            assertDetailAtDebug("Graph download failed (attempt")
            assertDetailAtDebug("Graph download failed after")
        }

    @Test
    fun `a sharing link whose answer does not parse`() =
        runTest {
            val service = graph { if (it.method == HttpMethod.Post) ok("""{"link": $SECRET""") else ok(item()) }

            assertNull(service.createSharingLink(PATH))

            assertDetailAtDebug("Failed to parse sharing link response", shown = "Json")
        }

    @Test
    fun `subscription calls that fail`() =
        runTest {
            val service = graph { throw IOException("no route for $SECRET") }

            assertNull(service.createSubscription("https://hook.example/x", "2030-01-01T00:00:00Z"))
            service.renewSubscription("s", "2030-01-01T00:00:00Z")
            service.deleteSubscription("s")

            for (verb in listOf("create", "renew", "delete")) assertDetailAtDebug("Failed to $verb subscription")
        }

    @Test
    fun `an answer with a status is named by the exception's class and that status`() =
        runTest {
            val service = graph { respond("""{"error":{"code":"accessDenied","message":"no $SECRET"}}""", HttpStatusCode.Forbidden, json) }

            assertNull(service.createSubscription("https://hook.example/x", "2030-01-01T00:00:00Z"))

            assertEquals(listOf("Failed to create subscription: GraphApiException 403: (at DEBUG)"), texts("Failed to create subscription", debug = false))
            assertDetailAtDebug("Failed to create subscription", shown = "GraphApiException 403")
        }

    @Test
    fun `an exception without a status is named by its class alone`() =
        runTest {
            graph { throw IOException("no route for $SECRET") }.deleteSubscription("s")

            assertEquals(listOf("Failed to delete subscription: IOException: (at DEBUG)"), texts("Failed to delete subscription", debug = false))
        }

    @Test
    fun `a token request that breaks off`() =
        runTest {
            val oauth = OAuthService(config(), httpClient = HttpClient(MockEngine { throw IOException("no route for $SECRET") }))

            assertFails { oauth.refreshToken("refresh") }

            assertDetailAtDebug("auth POST failed (attempt")
            assertDetailAtDebug("auth POST failed after")
        }

    // ── endpoints ─────────────────────────────────────────────────────────────

    @Test
    fun `a refused or throttled request is named by its endpoint class, not by the path in its URL`() =
        runTest {
            var calls = 0
            val service =
                graph {
                    when (calls++) {
                        0 -> refused(HttpStatusCode.Unauthorized)
                        1 -> respond("{}", HttpStatusCode.TooManyRequests, headersOf(HttpHeaders.RetryAfter, "1"))
                        else -> ok(item())
                    }
                }

            service.getItemByPath(PATH)

            assertContains(texts("Got 401 on", debug = false).single(), "GET /v1.0/me/drive/root:{path}")
            assertContains(texts("throttled, waiting", debug = false).single(), "GET /v1.0/me/drive/root:{path}")
        }

    @Test
    fun `an endpoint that is no usable URL is named without anything of it`() {
        for (url in listOf("https://graph.microsoft.com/v1.0/me/drive/root:/$SECRET plan.bin", "https://graph.microsoft.com/%zz$SECRET", "mailto:$SECRET", "/$SECRET", "https://graph.microsoft.com")) {
            assertEquals("GET (unparsable URL)", graphEndpointClass(HttpMethod.Get, url), url)
        }
    }

    private companion object {
        const val SECRET = "geheim"
        const val NAME = "$SECRET.bin"
        const val PATH = "/$NAME"
    }
}
