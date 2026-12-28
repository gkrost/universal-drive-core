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
import io.ktor.http.content.TextContent
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * #1672: `createUploadSession` with `fail` creates an empty item under the real name at once (OneDrive Personal, #69). When its
 * answer never arrives, the engine holds neither the session nor the item's id, and the next create of the file meets the item.
 *
 * Invariants, one test each:
 * 1. the answer is lost on a dropped connection: the retry leaves one item, with the content, under the real name;
 * 2. the engine is killed before it stored the session: the same after the restart;
 * 3. an empty file somebody else made after a request that never reached the drive is kept, the upload lands beside it;
 * 4. so is an empty file that was there before the request, even one that carries the local file's own times;
 * 5. so is one that appears after a request the drive refused: a refusal reserved nothing.
 *
 * The fake drive gives the empty item the `fileSystemInfo` of the session's request. That a real drive does so is not measured.
 */
class OneDriveLostSessionAnswerTest {
    private val size = 5 * 1024 * 1024
    private lateinit var profile: Path
    private lateinit var afterKill: Path
    private lateinit var local: Path

    @BeforeTest
    fun setUp() {
        profile = TestScratch.directory("ud-lost-answer")
        afterKill = TestScratch.directory("ud-lost-answer-restart")
        local = TestScratch.file("ud-lost-answer", ".bin").also { Files.write(it, ByteArray(size) { 7 }) }
    }

    @AfterTest
    fun tearDown() {
        for (dir in listOf(profile, afterKill)) Files.walk(dir).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
        Files.deleteIfExists(local)
    }

    private data class Item(val id: String, val size: Long, val created: Instant, val times: JsonObject?)

    private enum class SessionCreate { ANSWERED, ANSWER_LOST, NEVER_ARRIVES, REFUSED }

    // The drive's root folder by name. Its clock runs, two hours ahead of this computer's.
    private inner class Drive {
        val items = linkedMapOf<String, Item>()
        var sessionCreate = SessionCreate.ANSWERED
        var onReserved: () -> Unit = {}
        private var requestedTimes: JsonObject? = null
        private var target = "" to ""

        fun now(): Instant = Instant.now().plus(Duration.ofHours(2))

        fun sizes(): Map<String, Long> = items.mapValues { it.value.size }

        fun engine() = MockEngine { answer(it) }

        private fun MockRequestHandleScope.json(body: String, status: HttpStatusCode = HttpStatusCode.OK) =
            respond(
                body,
                status,
                headersOf(
                    HttpHeaders.ContentType to listOf("application/json"),
                    HttpHeaders.Date to listOf(DateTimeFormatter.RFC_1123_DATE_TIME.format(now().atZone(ZoneOffset.UTC))),
                ),
            )

        private fun itemJson(name: String, item: Item) =
            """{"id":"${item.id}","name":"$name","size":${item.size},"eTag":"etag-${item.id}-${item.size}","createdDateTime":"${item.created}",
               "file":{"mimeType":"application/octet-stream"},"fileSystemInfo":${item.times ?: "{}"},"parentReference":{"path":"/drive/root:"}}"""

        private fun MockRequestHandleScope.answer(request: HttpRequestData): HttpResponseData {
            val path = request.url.encodedPath.replace("%20", " ")
            val name = path.substringAfter("root:/", "").substringBefore(":/")
            return when {
                request.method == HttpMethod.Post && path.endsWith("/createUploadSession") -> createSession(request, name)
                request.method == HttpMethod.Put && request.url.host == "upload.example" -> {
                    val (itemName, id) = target
                    items[itemName] = Item(id, size.toLong(), items[itemName]?.created ?: now(), requestedTimes)
                    json(itemJson(itemName, items.getValue(itemName)), HttpStatusCode.Created)
                }
                path.endsWith("/children") -> json("""{"value":[${items.entries.joinToString(",") { itemJson(it.key, it.value) }}]}""")
                path.endsWith("/root") -> json("""{"id":"root-id","name":"root","folder":{},"root":{}}""")
                name in items -> json(itemJson(name, items.getValue(name)))
                else -> json("""{"error":{"code":"itemNotFound","message":"none"}}""", HttpStatusCode.NotFound)
            }
        }

        private fun MockRequestHandleScope.createSession(request: HttpRequestData, name: String): HttpResponseData {
            if (sessionCreate == SessionCreate.NEVER_ARRIVES) throw java.io.IOException("connection refused")
            if (sessionCreate == SessionCreate.REFUSED) return json("""{"error":{"code":"accessDenied","message":"no"}}""", HttpStatusCode.Forbidden)
            val body = org.krost.unidrive.UnidriveJson.parseToJsonElement((request.body as TextContent).text).jsonObject.getValue("item").jsonObject
            val existing = items[name]
            requestedTimes = body["fileSystemInfo"]?.jsonObject
            when (body.getValue("@microsoft.graph.conflictBehavior").jsonPrimitive.content) {
                "rename" -> target = name.replace(".", " 1.") to "copy-id"
                "replace" -> {
                    if (existing == null || request.headers[HttpHeaders.IfMatch] != "etag-${existing.id}-${existing.size}") {
                        return json("""{"error":{"code":"preconditionFailed","message":"changed"}}""", HttpStatusCode.PreconditionFailed)
                    }
                    target = name to existing.id
                }
                else -> {
                    if (existing != null) return json("""{"error":{"code":"nameAlreadyExists","message":"name exists"}}""", HttpStatusCode.Conflict)
                    items[name] = Item("reserved-id", 0, now(), requestedTimes)
                    target = name to "reserved-id"
                    onReserved()
                    if (sessionCreate == SessionCreate.ANSWER_LOST) throw java.io.IOException("connection reset")
                }
            }
            return json("""{"uploadUrl":"https://upload.example/s","expirationDateTime":"2099-01-01T00:00:00Z"}""")
        }
    }

    // An engine on [folder] that has talked to the drive before, as every running one has.
    private suspend fun engineOn(folder: Path, drive: Drive, block: suspend (OneDriveProvider) -> Unit) {
        val graph = GraphApiService(config = OneDriveConfig(tokenPath = folder), httpClient = HttpClient(drive.engine()), tokenProvider = { _, _ -> "test-token" })
        val provider = OneDriveProvider(graphApi = graph)
        try {
            graph.getItemByPath("/")
            block(provider)
        } finally {
            provider.close()
        }
    }

    private suspend fun OneDriveProvider.create() = upload(local, "/big.bin", existingRemoteId = null)

    private fun copyProfile() =
        Files.list(profile).use { files -> files.forEach { Files.copy(it, afterKill.resolve(it.fileName.toString())) } }

    private fun localTimes(): JsonObject {
        val source = org.krost.unidrive.PathUploadSource(local)
        return JsonObject(
            mapOf(
                "createdDateTime" to JsonPrimitive(Instant.ofEpochMilli(source.createdMillis ?: source.modifiedMillis).toString()),
                "lastModifiedDateTime" to JsonPrimitive(Instant.ofEpochMilli(source.modifiedMillis).toString()),
            ),
        )
    }

    @Test
    fun `a create whose session answer was lost is completed under the real name by its retry`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.sessionCreate = SessionCreate.ANSWER_LOST
                assertFailsWith<java.io.IOException> { provider.create() }
                assertEquals(mapOf("big.bin" to 0L), drive.sizes(), "the drive created the empty item")
                drive.sessionCreate = SessionCreate.ANSWERED

                provider.create()
            }

            assertEquals(mapOf("big.bin" to size.toLong()), drive.sizes(), "one item, with the content, under the real name")
        }

    @Test
    fun `an engine killed before it stored its session completes the upload under the real name after the restart`() =
        runTest {
            val drive = Drive()
            // The profile folder as the kill leaves it: whatever the first engine still writes does not reach the second.
            drive.onReserved = { copyProfile() }
            drive.sessionCreate = SessionCreate.ANSWER_LOST
            engineOn(profile, drive) { assertFailsWith<java.io.IOException> { it.create() } }
            drive.sessionCreate = SessionCreate.ANSWERED

            engineOn(afterKill, drive) { it.create() }

            assertEquals(mapOf("big.bin" to size.toLong()), drive.sizes(), "one item, with the content, under the real name")
        }

    @Test
    fun `an empty file somebody else made after a create that never arrived is kept`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.sessionCreate = SessionCreate.NEVER_ARRIVES
                assertFailsWith<java.io.IOException> { provider.create() }
                val made = drive.now()
                val times = JsonObject(listOf("createdDateTime", "lastModifiedDateTime").associateWith { JsonPrimitive(made.toString()) })
                drive.items["big.bin"] = Item("foreign-id", 0, made, times)
                drive.sessionCreate = SessionCreate.ANSWERED

                provider.create()
            }

            assertEquals(mapOf("big.bin" to 0L, "big 1.bin" to size.toLong()), drive.sizes())
            assertEquals("foreign-id", drive.items.getValue("big.bin").id)
        }

    @Test
    fun `an empty file that was there before a create that never arrived is kept`() =
        runTest {
            val drive = Drive()
            drive.items["big.bin"] = Item("foreign-id", 0, drive.now().minusSeconds(60), localTimes())
            engineOn(profile, drive) { provider ->
                drive.sessionCreate = SessionCreate.NEVER_ARRIVES
                assertFailsWith<java.io.IOException> { provider.create() }
                drive.sessionCreate = SessionCreate.ANSWERED

                provider.create()
            }

            assertEquals(mapOf("big.bin" to 0L, "big 1.bin" to size.toLong()), drive.sizes())
        }

    @Test
    fun `an empty file that appears after a refused create is kept`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.sessionCreate = SessionCreate.REFUSED
                assertFailsWith<GraphApiException> { provider.create() }
                drive.items["big.bin"] = Item("foreign-id", 0, drive.now(), localTimes())
                drive.sessionCreate = SessionCreate.ANSWERED

                provider.create()
            }

            assertEquals(mapOf("big.bin" to 0L, "big 1.bin" to size.toLong()), drive.sizes())
        }
}
