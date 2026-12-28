package org.krost.unidrive.onedrive

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.ClientVersion
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

class GraphUserAgentTest {
    private lateinit var dir: Path

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("ud-user-agent")
    }

    @AfterTest
    fun tearDown() {
        Files.walk(dir).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }

    private val json = headersOf(HttpHeaders.ContentType, "application/json")
    private val item = """{"id":"i1","name":"f.bin","size":4,"file":{"mimeType":"application/octet-stream"},"@microsoft.graph.downloadUrl":"https://cdn.example/f"}"""

    private fun service(
        engine: MockEngine,
        config: OneDriveConfig = OneDriveConfig(tokenPath = dir),
    ) = GraphApiService(config = config, engine = engine, tokenProvider = { _, _ -> "test-token" })

    @Test
    fun `delta, download url and upload url requests all carry the configured user agent`() =
        runTest {
            val seen = mutableMapOf<String, String?>()
            val engine =
                MockEngine { request ->
                    val url = request.url.toString()
                    seen[request.method.value + " " + url.substringBefore('?')] = request.headers[HttpHeaders.UserAgent]
                    when {
                        url.endsWith("/delta") -> respond("""{"value":[],"@odata.deltaLink":"https://graph.microsoft.com/v1.0/me/drive/root/delta?token=t"}""", HttpStatusCode.OK, json)
                        url == "https://cdn.example/f" -> respond("DATA", HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "application/octet-stream"))
                        url.contains("/items/i1") -> respond(item, HttpStatusCode.OK, json)
                        url.endsWith("/createUploadSession") -> respond("""{"uploadUrl":"https://upload.example/s","expirationDateTime":"2030-01-01T00:00:00Z"}""", HttpStatusCode.OK, json)
                        url == "https://upload.example/s" -> respond(item, HttpStatusCode.Created, json)
                        else -> respond("{}", HttpStatusCode.OK, json)
                    }
                }
            val svc = service(engine)
            val local = TestScratch.file(dir, "up", ".bin").also { Files.write(it, ByteArray(16)) }

            svc.getDelta()
            svc.downloadFile("i1", dir.resolve("out.bin"))
            svc.uploadLargeFile(local, "/f.bin")
            svc.close()

            assertTrue(seen.keys.any { it.endsWith("/delta") }, "delta request not observed: $seen")
            assertTrue(seen.keys.contains("GET https://cdn.example/f"), "download url request not observed: $seen")
            assertTrue(seen.keys.contains("PUT https://upload.example/s"), "upload url request not observed: $seen")
            seen.forEach { (req, ua) -> assertEquals(OneDriveConfig.DEFAULT_USER_AGENT, ua, "User-Agent on $req") }
        }

    @Test
    fun `a custom configured user agent is what is sent`() =
        runTest {
            var ua: String? = null
            val engine = MockEngine { request ->
                ua = request.headers[HttpHeaders.UserAgent]
                respond("""{"value":[]}""", HttpStatusCode.OK, json)
            }
            val svc = service(engine, OneDriveConfig(tokenPath = dir, userAgent = "ISV|Example|Probe/9.9"))

            svc.listChildren("/")
            svc.close()

            assertEquals("ISV|Example|Probe/9.9", ua)
        }

    // The announced version is process-wide: each test sets it itself and holds the lock, so none depends on run order.
    private fun <T> withAnnounced(
        version: String?,
        block: () -> T,
    ): T =
        synchronized(ClientVersion) {
            val before = System.getProperty(ClientVersion.PROPERTY)
            try {
                if (version == null) System.clearProperty(ClientVersion.PROPERTY) else ClientVersion.announce(version)
                block()
            } finally {
                if (before == null) System.clearProperty(ClientVersion.PROPERTY) else System.setProperty(ClientVersion.PROPERTY, before)
            }
        }

    @Test
    fun `the default user agent names the engine and the running build's version`() {
        val ua = withAnnounced("0.0.5+abc") { OneDriveConfig(tokenPath = dir).userAgent }
        assertEquals("ISV|Universal-Drive|universal-drive-core/0.0.5+abc", ua)
    }

    @Test
    fun `without an announced build the default user agent carries the fixed default version`() {
        val ua = withAnnounced(null) { OneDriveConfig(tokenPath = dir).userAgent }
        assertEquals("ISV|Universal-Drive|universal-drive-core/0.0.1", ua)
    }

    @Test
    fun `a config sends the version announced when it was built, not a later one`() {
        val earlier = withAnnounced("0.0.5+abc.dirty") { OneDriveConfig(tokenPath = dir) }
        val sent = mutableListOf<String?>()
        withAnnounced("0.0.6") {
            for (config in listOf(earlier, OneDriveConfig(tokenPath = dir))) {
                val engine = MockEngine { request ->
                    sent += request.headers[HttpHeaders.UserAgent]
                    respond("""{"value":[]}""", HttpStatusCode.OK, json)
                }
                val svc = service(engine, config)
                runBlocking { svc.listChildren("/") }
                svc.close()
            }
        }
        assertEquals(
            listOf<String?>("ISV|Universal-Drive|universal-drive-core/0.0.5+abc.dirty", "ISV|Universal-Drive|universal-drive-core/0.0.6"),
            sent,
        )
    }
}
