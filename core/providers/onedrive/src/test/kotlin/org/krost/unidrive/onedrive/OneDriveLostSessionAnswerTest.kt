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
import java.time.temporal.ChronoUnit
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1672: a chunked create makes its empty item itself, records the id from the answer and opens the session on that id. Before, a
 * `fail` session made the item, and a session answer that never arrived left the engine with neither the session nor the id.
 *
 * Invariants, one test each:
 * 1. the answer of the item's create is lost on a dropped connection: the retry leaves one item, with the content, under the real name;
 * 2. the engine is killed before it recorded the id: the same after the restart;
 * 3. the answer of the session is lost: the same, by the recorded id;
 * 4. an empty file somebody else made after a request that never reached the drive is kept, the upload lands beside it;
 * 5. so is an empty file that was there before the request, even one that carries the local file's own times;
 * 6. so is one made in the very second of the request, which its whole-second stamp cannot tell from an older one;
 * 7. so is one that appears after a request the drive refused: a refusal made nothing;
 * 8. an item somebody wrote into before its session is kept, the upload lands beside it;
 * 9. an upload without a fault costs one create, one read-back and one session, and leaves no note;
 * 10. a keep-both upload makes no item of its own and leaves no note;
 * 11. an upload the drive refuses for good leaves no empty item behind;
 * 12. a drive that refuses the item's create gets the `fail` session it always got;
 * 13. an item whose read-back leaves out its size, its file facet or its eTag gets no session: it stays, the upload lands beside it;
 * 14. a read-back that is complete on a later try goes through;
 * 15. a recorded empty item met again is completed into only when its answer proves it empty and names an eTag.
 *
 * No test may see a `replace` session without `If-Match`: the fake grants one, as the service does, and [tearDown] fails on it.
 *
 * The fake drive does what OneDrive Personal was measured to do on 2026-12-28: a create through `children` keeps the file times it is
 * asked for, to the second, and shows them, under a new eTag, on a read-back only; a `fail` session gives its item the server's time
 * and ignores the ones asked for; a creation stamp is in whole seconds, a second ahead of the answer's `Date`.
 */
class OneDriveLostSessionAnswerTest {
    private val size = 5 * 1024 * 1024
    private lateinit var profile: Path
    private lateinit var afterKill: Path
    private lateinit var local: Path
    private val unguardedReplaces = mutableListOf<String>()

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
        assertEquals(emptyList(), unguardedReplaces, "a replace session on an existing item always carries If-Match")
    }

    private data class Item(val id: String, val size: Long, val created: Instant, val times: JsonObject?, val version: Int = 1)

    private enum class Answer { ANSWERED, LOST, NEVER_ARRIVES, REFUSED }

    // The drive's root folder by name. Its clock runs, two hours ahead of this computer's, unless [fixed] stops it.
    private inner class Drive(private val fixed: Instant? = null) {
        val items = linkedMapOf<String, Item>()
        val requests = mutableListOf<String>()
        var itemCreate = Answer.ANSWERED
        var sessionCreate = Answer.ANSWERED
        var refuseChunks = false
        var editRead: (String) -> String = { it }
        var onCreated: () -> Unit = {}
        private var target = "" to ""

        fun now(): Instant = fixed ?: Instant.now().plus(Duration.ofHours(2))

        private fun stamp(): Instant = now().plusSeconds(1).truncatedTo(ChronoUnit.SECONDS)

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

        private fun MockRequestHandleScope.refusal(status: HttpStatusCode, code: String) =
            json("""{"error":{"code":"$code","message":"no"}}""", status)

        private fun eTag(item: Item) = "etag-${item.id}-${item.version}"

        private fun itemJson(name: String, item: Item) =
            """{"id":"${item.id}","name":"$name","size":${item.size},"eTag":"${eTag(item)}","createdDateTime":"${item.created}",
               "file":{"mimeType":"application/octet-stream"},"fileSystemInfo":${item.times ?: "{}"},"parentReference":{"path":"/drive/root:"}}"""

        private fun bodyOf(request: HttpRequestData) =
            org.krost.unidrive.UnidriveJson.parseToJsonElement((request.body as TextContent).text).jsonObject

        private fun MockRequestHandleScope.answer(request: HttpRequestData): HttpResponseData {
            val path = request.url.encodedPath.replace("%20", " ")
            val name = path.substringAfter("root:/", "").substringBefore(":/")
            val byId = items.entries.firstOrNull { it.value.id == path.substringAfter("/items/", "").substringBefore('/') }
            requests += request.method.value + " " + (if (request.url.host == "upload.example") "upload-url" else path.substringAfter("/drive/"))
            return when {
                request.method == HttpMethod.Post && path.endsWith("/children") -> createItem(bodyOf(request))
                request.method == HttpMethod.Post && path.endsWith("/createUploadSession") -> createSession(request, byId?.key ?: name)
                request.method == HttpMethod.Put && request.url.host == "upload.example" -> {
                    if (refuseChunks) return refusal(HttpStatusCode.Forbidden, "accessDenied")
                    val (itemName, id) = target
                    items[itemName] = Item(id, size.toLong(), items[itemName]?.created ?: stamp(), null, version = 9)
                    json(itemJson(itemName, items.getValue(itemName)), HttpStatusCode.Created)
                }
                request.method == HttpMethod.Delete && request.url.host == "upload.example" -> respond("", HttpStatusCode.NoContent)
                request.method == HttpMethod.Delete -> {
                    if (byId != null && request.headers[HttpHeaders.IfMatch] == eTag(byId.value)) items.remove(byId.key)
                    respond("", HttpStatusCode.NoContent)
                }
                path.endsWith("/children") -> json("""{"value":[${items.entries.joinToString(",") { itemJson(it.key, it.value) }}]}""")
                path.endsWith("/root") -> json("""{"id":"root-id","name":"root","folder":{},"root":{}}""")
                byId != null -> json(editRead(itemJson(byId.key, byId.value)))
                name in items -> json(editRead(itemJson(name, items.getValue(name))))
                else -> refusal(HttpStatusCode.NotFound, "itemNotFound")
            }
        }

        private fun MockRequestHandleScope.createItem(body: JsonObject): HttpResponseData {
            if (itemCreate == Answer.NEVER_ARRIVES) throw java.io.IOException("connection refused")
            if (itemCreate == Answer.REFUSED) return refusal(HttpStatusCode.Forbidden, "accessDenied")
            assertEquals("fail", body.getValue("@microsoft.graph.conflictBehavior").jsonPrimitive.content, "a create never replaces")
            val name = body.getValue("name").jsonPrimitive.content
            if (name in items) return refusal(HttpStatusCode.Conflict, "nameAlreadyExists")
            val asked = body["fileSystemInfo"]?.jsonObject.orEmpty()
            val kept = JsonObject(asked.mapValues { JsonPrimitive(Instant.parse(it.value.jsonPrimitive.content).truncatedTo(ChronoUnit.SECONDS).toString()) })
            val made = Item("own-id", 0, stamp(), null)
            items[name] = made.copy(times = kept, version = 2)
            onCreated()
            if (itemCreate == Answer.LOST) throw java.io.IOException("connection reset")
            return json(itemJson(name, made), HttpStatusCode.Created)
        }

        private fun MockRequestHandleScope.createSession(request: HttpRequestData, name: String): HttpResponseData {
            if (sessionCreate == Answer.NEVER_ARRIVES) throw java.io.IOException("connection refused")
            if (sessionCreate == Answer.REFUSED) return refusal(HttpStatusCode.Forbidden, "accessDenied")
            val existing = items[name]
            when (bodyOf(request).getValue("item").jsonObject.getValue("@microsoft.graph.conflictBehavior").jsonPrimitive.content) {
                "rename" -> target = name.replace(".", " 1.") to "copy-id"
                "replace" -> {
                    val guard = request.headers[HttpHeaders.IfMatch]
                    if (guard.isNullOrBlank()) unguardedReplaces += name
                    if (existing == null || (!guard.isNullOrBlank() && guard != eTag(existing))) return refusal(HttpStatusCode.PreconditionFailed, "preconditionFailed")
                    target = name to existing.id
                }
                else -> {
                    if (existing != null) return refusal(HttpStatusCode.Conflict, "nameAlreadyExists")
                    val made = stamp()
                    items[name] = Item("reserved-id", 0, made, timesOf(made))
                    target = name to "reserved-id"
                }
            }
            if (sessionCreate == Answer.LOST) throw java.io.IOException("connection reset")
            return json("""{"uploadUrl":"https://upload.example/s","expirationDateTime":"2099-01-01T00:00:00Z"}""")
        }
    }

    private fun timesOf(time: Instant) = JsonObject(listOf("createdDateTime", "lastModifiedDateTime").associateWith { JsonPrimitive(time.toString()) })

    private fun noteLeft() = "/big.bin" in Files.list(profile).use { files -> files.filter { it.fileName.toString() == UploadReservationStore.ANNOUNCEMENTS_FILE_NAME }.toList() }.joinToString { Files.readString(it) }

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

    // The local file's times as the drive keeps them.
    private fun localTimes(): JsonObject {
        val source = org.krost.unidrive.PathUploadSource(local)
        val kept = { millis: Long -> JsonPrimitive(Instant.ofEpochMilli(millis).truncatedTo(ChronoUnit.SECONDS).toString()) }
        return JsonObject(mapOf("createdDateTime" to kept(source.createdMillis ?: source.modifiedMillis), "lastModifiedDateTime" to kept(source.modifiedMillis)))
    }

    private val whole = mapOf("big.bin" to size.toLong())
    private val keptBoth = mapOf("big.bin" to 0L, "big 1.bin" to size.toLong())

    @Test
    fun `a create whose answer was lost is completed under the real name by its retry`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.itemCreate = Answer.LOST
                assertFailsWith<java.io.IOException> { provider.create() }
                assertEquals(mapOf("big.bin" to 0L), drive.sizes(), "the drive created the empty item")
                drive.itemCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(whole, drive.sizes(), "one item, with the content, under the real name")
        }

    @Test
    fun `an engine killed before it recorded the item completes the upload under the real name after the restart`() =
        runTest {
            val drive = Drive()
            // The profile folder as the kill leaves it: whatever the first engine still writes does not reach the second.
            drive.onCreated = { copyProfile() }
            drive.itemCreate = Answer.LOST
            engineOn(profile, drive) { assertFailsWith<java.io.IOException> { it.create() } }
            drive.itemCreate = Answer.ANSWERED

            engineOn(afterKill, drive) { it.create() }

            assertEquals(whole, drive.sizes(), "one item, with the content, under the real name")
        }

    @Test
    fun `a create whose session answer was lost is completed under the real name by its retry`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.sessionCreate = Answer.LOST
                assertFailsWith<java.io.IOException> { provider.create() }
                assertTrue(UploadReservationStore(profile).holds("/big.bin", "own-id"), "the id is known without the session")
                drive.sessionCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(whole, drive.sizes())
        }

    @Test
    fun `an empty file somebody else made after a create that never arrived is kept`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.itemCreate = Answer.NEVER_ARRIVES
                assertFailsWith<java.io.IOException> { provider.create() }
                val made = drive.now().plusSeconds(1)
                drive.items["big.bin"] = Item("foreign-id", 0, made, timesOf(made))
                drive.itemCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(keptBoth, drive.sizes())
            assertEquals("foreign-id", drive.items.getValue("big.bin").id)
        }

    @Test
    fun `an empty file that was there before a create that never arrived is kept`() =
        runTest {
            val drive = Drive()
            drive.items["big.bin"] = Item("foreign-id", 0, drive.now().minusSeconds(60), localTimes())
            engineOn(profile, drive) { provider ->
                drive.itemCreate = Answer.NEVER_ARRIVES
                assertFailsWith<java.io.IOException> { provider.create() }
                drive.itemCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(keptBoth, drive.sizes())
        }

    @Test
    fun `an empty file made in the second of a create that never arrived is kept`() =
        runTest {
            val second = Instant.parse("2026-12-28T12:00:00Z")
            val drive = Drive(fixed = second)
            drive.items["big.bin"] = Item("foreign-id", 0, second, localTimes())
            engineOn(profile, drive) { provider ->
                drive.itemCreate = Answer.NEVER_ARRIVES
                assertFailsWith<java.io.IOException> { provider.create() }
                drive.itemCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(keptBoth, drive.sizes(), "a whole-second stamp cannot tell it from an older file")
        }

    @Test
    fun `an empty file that appears after a refused create is kept`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.itemCreate = Answer.REFUSED
                drive.sessionCreate = Answer.REFUSED
                assertFailsWith<GraphApiException> { provider.create() }
                drive.items["big.bin"] = Item("foreign-id", 0, drive.now().plusSeconds(1), localTimes())
                drive.itemCreate = Answer.ANSWERED
                drive.sessionCreate = Answer.ANSWERED

                provider.create()
            }

            assertEquals(keptBoth, drive.sizes())
        }

    @Test
    fun `an item somebody wrote into before its session is kept and the upload lands beside it`() =
        runTest {
            val drive = Drive()
            drive.onCreated = { drive.items["big.bin"] = drive.items.getValue("big.bin").copy(size = 3, version = 3) }

            engineOn(profile, drive) { assertTrue(it.create().keptBoth) }

            assertEquals(mapOf("big.bin" to 3L, "big 1.bin" to size.toLong()), drive.sizes())
        }

    @Test
    fun `an upload without a fault makes one item, reads it back, and leaves no note`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.requests.clear()
                provider.create()
            }

            assertEquals(listOf("POST root/children", "GET items/own-id", "POST items/own-id/createUploadSession", "PUT upload-url"), drive.requests)
            assertEquals(whole, drive.sizes())
            assertFalse(noteLeft())
            assertFalse(UploadReservationStore(profile).holds("/big.bin", "own-id"), "a full item is nobody's reservation")
        }

    @Test
    fun `a keep-both upload makes no empty item of its own and leaves no note`() =
        runTest {
            val drive = Drive()
            drive.items["big.bin"] = Item("foreign-id", 5, drive.now().minusSeconds(60), null)
            engineOn(profile, drive) { provider ->
                drive.requests.clear()
                assertEquals("copy-id", provider.create().id)
            }

            assertEquals(1, drive.requests.count { it == "POST root/children" }, "only the create asks for an item: ${drive.requests}")
            assertFalse(noteLeft())
        }

    @Test
    fun `an upload the drive refuses for good leaves no empty item behind`() =
        runTest {
            val drive = Drive()
            engineOn(profile, drive) { provider ->
                drive.refuseChunks = true
                assertFailsWith<GraphApiException> { provider.create() }
                assertEquals(emptyMap(), drive.sizes(), "refused by its chunks")

                drive.sessionCreate = Answer.REFUSED
                assertFailsWith<GraphApiException> { provider.create() }
                assertEquals(emptyMap(), drive.sizes(), "refused by its session")
            }
        }

    @Test
    fun `a drive that refuses the item's create gets the fail session it always got`() =
        runTest {
            val drive = Drive()
            drive.itemCreate = Answer.REFUSED

            engineOn(profile, drive) { assertEquals("reserved-id", it.create().id) }

            assertEquals(whole, drive.sizes())
            assertTrue("POST root:/big.bin:/createUploadSession" in drive.requests, "${drive.requests}")
        }

    private fun without(field: String): (String) -> String = { item ->
        val value = mapOf("size" to "\\d+", "eTag" to "\"[^\"]*\"", "file" to "\\{[^}]*\\}").getValue(field)
        item.replace(Regex("\"$field\":$value,"), "").also { check(it != item) { "no $field in $item" } }
    }

    private val blankETag: (String) -> String = { it.replace(Regex("\"eTag\":\"[^\"]*\""), "\"eTag\":\" \"") }

    private fun Drive.count(request: String) = requests.count { it == request }

    private suspend fun assertNoSessionOnItsItem(edit: (String) -> String) {
        val drive = Drive().apply { editRead = edit }

        engineOn(profile, drive) { assertTrue(it.create().keptBoth) }

        assertEquals(keptBoth, drive.sizes())
        assertEquals(0, drive.count("POST items/own-id/createUploadSession"), "${drive.requests}")
        assertEquals(3, drive.count("GET items/own-id"), "an incomplete answer is asked for again: ${drive.requests}")
    }

    @Test
    fun `a read-back without a size gets no session`() = runTest { assertNoSessionOnItsItem(without("size")) }

    @Test
    fun `a read-back without a file facet gets no session`() = runTest { assertNoSessionOnItsItem(without("file")) }

    @Test
    fun `a read-back without an eTag gets no session`() = runTest { assertNoSessionOnItsItem(without("eTag")) }

    @Test
    fun `a read-back with a blank eTag gets no session`() = runTest { assertNoSessionOnItsItem(blankETag) }

    @Test
    fun `bytes somebody wrote survive a read-back without a size`() =
        runTest {
            val drive = Drive().apply { editRead = without("size") }
            drive.onCreated = { drive.items["big.bin"] = drive.items.getValue("big.bin").copy(size = 3, version = 3) }

            engineOn(profile, drive) { assertTrue(it.create().keptBoth) }

            assertEquals(mapOf("big.bin" to 3L, "big 1.bin" to size.toLong()), drive.sizes())
        }

    @Test
    fun `a read-back that is complete on the second try goes through`() =
        runTest {
            for (field in listOf("size", "file", "eTag")) {
                val drive = Drive()
                var reads = 0
                engineOn(profile, drive) { provider ->
                    drive.editRead = { if (reads++ == 0) without(field)(it) else it }
                    assertFalse(provider.create().keptBoth, field)
                }

                assertEquals(whole, drive.sizes(), field)
                assertEquals(2, drive.count("GET items/own-id"), "$field: ${drive.requests}")
                assertEquals(1, drive.count("POST items/own-id/createUploadSession"), "$field: ${drive.requests}")
            }
        }

    private suspend fun assertRecordedItemIsKept(edit: (String) -> String) {
        val drive = Drive()
        engineOn(profile, drive) { provider ->
            drive.sessionCreate = Answer.LOST
            assertFailsWith<java.io.IOException> { provider.create() }
            drive.sessionCreate = Answer.ANSWERED
            drive.editRead = edit

            provider.create()
        }

        assertEquals(keptBoth, drive.sizes())
    }

    @Test
    fun `a recorded empty item met again without a size is kept`() = runTest { assertRecordedItemIsKept(without("size")) }

    @Test
    fun `a recorded empty item met again with a blank eTag is kept`() = runTest { assertRecordedItemIsKept(blankETag) }
}
