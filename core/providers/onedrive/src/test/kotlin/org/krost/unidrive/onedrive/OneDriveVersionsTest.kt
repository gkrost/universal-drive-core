package org.krost.unidrive.onedrive

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.VersionRestoreOutcome
import org.krost.unidrive.testing.TestScratch
import org.krost.unidrive.testing.served
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * #850 on a MockEngine Graph: `GET {item}/versions` (paged by `@odata.nextLink`, the first entry the current content) and
 * `POST {item}/versions/{id}/restoreVersion` (204). The shapes are Graph's documented ones; no live account was called.
 */
class OneDriveVersionsTest {
    private val json = headersOf(HttpHeaders.ContentType, "application/json")

    private val page1 =
        """{"value":[
            {"id":"3.0","lastModifiedDateTime":"2026-12-03T10:00:00Z","size":300,"lastModifiedBy":{"user":{"displayName":"Ada"}}},
            {"id":"2.0","lastModifiedDateTime":"2026-12-02T10:00:00Z","size":200}
        ],"@odata.nextLink":"https://graph.microsoft.com/v1.0/me/drive/items/FILE1/versions?${'$'}skiptoken=p2"}"""
    private val page2 = """{"value":[{"id":"1.0","lastModifiedDateTime":"2026-12-01T10:00:00Z","size":100}]}"""

    private fun provider(handler: suspend MockRequestHandleScope.(HttpRequestData) -> HttpResponseData): Pair<OneDriveProvider, MockEngine> {
        val engine = MockEngine(handler)
        val config = OneDriveConfig(tokenPath = TestScratch.directory("od-versions"))
        val api = GraphApiService(config = config, httpClient = HttpClient(engine), tokenProvider = { _, _ -> "test-token" })
        return OneDriveProvider(config, graphApi = api) to engine
    }

    private fun item(id: String, name: String) = """{"id":"$id","name":"$name","parentReference":{"path":"/drive/root:"}}"""

    private fun graph(restoreStatus: HttpStatusCode = HttpStatusCode.NoContent): suspend MockRequestHandleScope.(HttpRequestData) -> HttpResponseData =
        { request ->
            val path = request.url.encodedPath
            when {
                request.method == HttpMethod.Get && path.endsWith("root:/doc.txt") -> respond(item("FILE1", "doc.txt"), HttpStatusCode.OK, json)
                request.method == HttpMethod.Get && path.endsWith("root:/gone.txt") -> respond("""{"error":{"code":"itemNotFound"}}""", HttpStatusCode.NotFound, json)
                request.method == HttpMethod.Get && path.endsWith("root:/moved.txt") -> respond(item("FILE1", "moved.txt"), HttpStatusCode.OK, json)
                request.method == HttpMethod.Get && path.endsWith("root:/a.txt") -> respond(item("OTHER", "a.txt"), HttpStatusCode.OK, json)
                request.method == HttpMethod.Get && path.endsWith("/items/FILE1/versions") && "skiptoken" in request.url.toString() -> respond(page2, HttpStatusCode.OK, json)
                request.method == HttpMethod.Get && path.endsWith("/items/FILE1/versions") -> respond(page1, HttpStatusCode.OK, json)
                request.method == HttpMethod.Get && path.endsWith("/items/GONE/versions") -> respond("""{"error":{"code":"itemNotFound"}}""", HttpStatusCode.NotFound, json)
                request.method == HttpMethod.Post && path.endsWith("/restoreVersion") -> respond("", restoreStatus)
                else -> error("unexpected request: ${request.method.value} ${request.url}")
            }
        }

    @Test
    fun `OneDrive declares remote versions and lists every page newest first with the current one marked`() =
        runBlocking<Unit> {
            val (provider, _) = provider(graph())
            try {
                assertTrue(Capability.RemoteVersions in provider.capabilities())
                val versions = provider.listVersions("/doc.txt", remoteId = "FILE1").served()
                assertEquals(listOf("3.0", "2.0", "1.0"), versions.map { v -> v.id })
                assertEquals(listOf(true, false, false), versions.map { v -> v.current })
                assertEquals(Instant.parse("2026-12-03T10:00:00Z"), versions[0].modified)
                assertEquals(300L, versions[0].size)
                assertEquals("Ada", versions[0].author)
                assertNull(versions[1].author)
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a restore posts restoreVersion for an older version only`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertEquals(VersionRestoreOutcome.Restored("/doc.txt"), provider.restoreVersion("/doc.txt", "2.0", remoteId = "FILE1").served())
                val posts = engine.requestHistory.filter { r -> r.method == HttpMethod.Post }
                assertEquals(1, posts.size)
                assertTrue(posts.single().url.encodedPath.endsWith("/items/FILE1/versions/2.0/restoreVersion"), posts.single().url.toString())
            } finally {
                provider.close()
            }
        }

    @Test
    fun `the current version and an unknown id are refused without a write`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertEquals(VersionRestoreOutcome.AlreadyCurrent, provider.restoreVersion("/doc.txt", "3.0", remoteId = "FILE1").served())
                assertEquals(VersionRestoreOutcome.NotAVersion, provider.restoreVersion("/doc.txt", "9.0", remoteId = "FILE1").served())
                assertTrue(engine.requestHistory.none { r -> r.method == HttpMethod.Post }, "no restore was sent")
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a restore Graph answers 404 for is not a version`() =
        runBlocking<Unit> {
            val (provider, _) = provider(graph(restoreStatus = HttpStatusCode.NotFound))
            try {
                assertEquals(VersionRestoreOutcome.NotAVersion, provider.restoreVersion("/doc.txt", "1.0", remoteId = "FILE1").served())
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a file Graph does not find is RemoteItemNotFoundException`() =
        runBlocking<Unit> {
            val (provider, _) = provider(graph())
            try {
                assertFailsWith<RemoteItemNotFoundException> { provider.listVersions("/gone.txt", remoteId = "GONE") }
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a restore whose id is no longer the file at the path sends no restore and refreshes nothing`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertFailsWith<RemoteItemNotFoundException> { provider.restoreVersion("/a.txt", "2.0", remoteId = "FILE1") }
                assertTrue(engine.requestHistory.none { r -> r.method == HttpMethod.Post }, "no restore was sent")
                assertTrue(engine.requestHistory.none { r -> "/versions" in r.url.encodedPath }, "no version call reached either file")
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a list whose id is no longer the file at the path reads no versions`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertFailsWith<RemoteItemNotFoundException> { provider.listVersions("/a.txt", remoteId = "FILE1") }
                assertTrue(engine.requestHistory.none { r -> "/versions" in r.url.encodedPath })
            } finally {
                provider.close()
            }
        }

    @Test
    fun `a file moved after listing is refused at its old path and still restorable at its new one`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertFailsWith<RemoteItemNotFoundException> { provider.restoreVersion("/a.txt", "2.0", remoteId = "FILE1") }
                assertEquals(VersionRestoreOutcome.Restored("/moved.txt"), provider.restoreVersion("/moved.txt", "2.0", remoteId = "FILE1").served())
                assertEquals(1, engine.requestHistory.count { r -> r.method == HttpMethod.Post })
            } finally {
                provider.close()
            }
        }

    @Test
    fun `OneDrive prunes no versions`() =
        runBlocking<Unit> {
            val (provider, engine) = provider(graph())
            try {
                assertIs<CapabilityResult.Unsupported>(provider.pruneVersions("/doc.txt", emptyList(), remoteId = "FILE1"))
                assertEquals(0, engine.requestHistory.size)
            } finally {
                provider.close()
            }
        }
}
