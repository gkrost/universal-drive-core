package org.krost.unidrive.onedrive

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * #1247: `include_shared` is retired (owner decisions 2026-12-10 and 2026-12-11). A profile that still sets the key loads
 * and gets one WARN; nothing reads `GET /me/drive/sharedWithMe` any more; a stored `shared:` row stays held by its id
 * prefix on every page of the plain delta (never deleted by the absence sweep).
 */
class IncludeSharedRetiredTest {
    private val tokenDir = TestScratch.directory("onedrive-include-shared")
    private val json = headersOf(HttpHeaders.ContentType, "application/json")
    private val deltaPage = """{"value":[],"@odata.deltaLink":"https://graph.microsoft.com/v1.0/me/drive/root/delta?token=T"}"""
    private lateinit var appender: ListAppender<ILoggingEvent>

    @BeforeTest
    fun attach() {
        appender = ListAppender<ILoggingEvent>().also { it.start() }
        (LoggerFactory.getLogger(OneDriveProviderFactory::class.java) as Logger).addAppender(appender)
    }

    @AfterTest
    fun detach() {
        (LoggerFactory.getLogger(OneDriveProviderFactory::class.java) as Logger).detachAppender(appender)
        appender.stop()
        tokenDir.toFile().deleteRecursively()
    }

    private fun warnings(): List<String> = appender.list.filter { it.level == Level.WARN }.map { it.formattedMessage }

    private fun create(factory: OneDriveProviderFactory, properties: Map<String, String?>): OneDriveProvider =
        (factory.create(properties, tokenDir) as OneDriveProvider)

    private fun recordingProvider(requests: MutableList<String>): OneDriveProvider {
        val engine =
            MockEngine { request ->
                requests += request.url.toString()
                respond(deltaPage, HttpStatusCode.OK, json)
            }
        val config = OneDriveConfig(tokenPath = tokenDir)
        return OneDriveProvider(config, graphApi = GraphApiService(config = config, httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" }))
    }

    @Test
    fun `a profile with include_shared = true logs one WARN naming the retirement and lists only its own drive`() =
        runTest {
            val factory = OneDriveProviderFactory(credentialProtector = null)

            create(factory, mapOf("include_shared" to "true")).close()
            create(factory, mapOf("include_shared" to "true")).close()

            val warns = warnings()
            assertEquals(1, warns.size, "exactly one WARN per process: $warns")
            assertTrue("include_shared is retired" in warns.single() && "shortcut to My files" in warns.single(), warns.single())

            val requests = mutableListOf<String>()
            val provider = recordingProvider(requests)
            provider.delta(null, null, null)
            assertTrue(requests.isNotEmpty() && requests.none { "sharedWithMe" in it }, "no request goes to sharedWithMe: $requests")
            provider.close()
        }

    @Test
    fun `include_shared set to false also loads and is named once as retired`() {
        val factory = OneDriveProviderFactory(credentialProtector = null)

        create(factory, mapOf("include_shared" to "false")).close()

        assertEquals(1, warnings().size, warnings().toString())
    }

    @Test
    fun `a profile without the key logs no retirement WARN`() {
        create(OneDriveProviderFactory(credentialProtector = null), emptyMap()).close()

        assertEquals(emptyList(), warnings())
    }

    @Test
    fun `stored shared rows stay held by their id prefix on every plain delta page with the key removed`() =
        runTest {
            val provider = recordingProvider(mutableListOf())

            val first = provider.delta(null, null, null)
            val resumed = provider.delta(first.cursor, null, null)
            val latest = assertIs<CapabilityResult.Success<org.krost.unidrive.DeltaPage>>(provider.deltaFromLatest()).value

            for (page in listOf(first, resumed, latest)) {
                assertEquals(setOf(SharedItemId.PREFIX), page.heldIdPrefixes, "the sweep keeps every shared: row")
                assertTrue(page.items.none { it.deleted }, "no tombstone for a shared row")
            }
            provider.close()
        }

    @Test
    fun `no request path to sharedWithMe is left`() {
        assertEquals(
            "GET /v1.0/me/drive/{id}",
            GraphEndpoints.classifier.classify("GET", "graph.microsoft.com", "/v1.0/me/drive/sharedWithMe"),
            "sharedWithMe is no longer a word of the endpoint allow-list",
        )
        assertTrue(GraphApiService::class.java.declaredMethods.none { it.name == "listSharedWithMe" })
    }
}
