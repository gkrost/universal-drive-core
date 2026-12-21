package org.krost.unidrive.internxt

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.request.HttpRequestData
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.http.headersOf
import io.ktor.utils.io.toByteArray
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.ProviderException
import org.krost.unidrive.TrashEmptyOutcome
import org.krost.unidrive.TrashItem
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail
import org.krost.unidrive.testing.served

/**
 * #500: the trash surface's wire and the provider's walk over it — the two page types the server sorts apart
 * (drive-server-wip `TrashController.getTrashedFilesPaginated`, `type=files|folders` mandatory, pages of at most
 * 50), the row mapping (plainName plus the type as the extension, the file's size, the trashing time), the
 * empty call's `processing`/`completed` answer (`TrashUseCases.emptyTrash` enqueues above 10,000 items), and the
 * selective purge: the API deletes by uuid with no trashed-status condition, so the provider lists the trash afresh right
 * before every delete, sends only what is still there, and never sends a refused delete again without listing first
 * (owner decision 2026-12-07; the #506 review had refused the selective purge outright).
 */
class InternxtTrashTest {
    private val trashRequests = mutableListOf<Pair<String, String>>() // "METHOD path?query" to body

    // The JSON of one file row, as the server writes it (the File domain plus the controller's parent/expiresAt
    // additions); keys the engine does not read are present, so the tolerant read is what is exercised.
    private fun fileRow(
        uuid: String,
        size: Long,
        deletedAt: String,
        plainName: String? = null,
        type: String = "bin",
    ): String {
        val pn = plainName?.let { """"plainName":"$it",""" } ?: ""
        return """{"id":1,"uuid":"$uuid","fileId":"bridge-$uuid","name":"enc-$uuid","type":"$type","size":$size,""" +
            """"bucket":"bucket-1","folderId":11,"folderUuid":"parent-1","encryptVersion":"03-aes","deleted":false,""" +
            """"removed":false,"deletedAt":"$deletedAt","userId":1,"creationTime":"2026-01-01T00:00:00.000Z",""" +
            """"modificationTime":"2026-01-01T00:00:00.000Z","createdAt":"2026-01-01T00:00:00.000Z",""" +
            """"updatedAt":"2026-11-05T09:00:00.000Z",${pn}"status":"TRASHED","isFavorite":false,""" +
            """"parent":{"plainName":"Documents","status":"TRASHED","uuid":"parent-1"},"expiresAt":null}"""
    }

    private fun folderRow(uuid: String, plainName: String): String =
        """{"id":2,"uuid":"$uuid","name":"enc-$uuid","plainName":"$plainName","bucket":null,"parentId":null,""" +
            """"folderUuid":null,"encryptVersion":"03-aes","deleted":false,"removed":false,"deletedAt":null,""" +
            """"userId":1,"createdAt":"2026-01-01T00:00:00.000Z","updatedAt":"2026-11-05T09:00:00.000Z",""" +
            """"status":"TRASHED","parent":{"plainName":null,"status":"EXISTS","uuid":"root"},"expiresAt":null}"""

    private fun page(vararg rows: String): String = """{"result":[${rows.joinToString(",")}]}"""

    /** The standard fixture: two full files pages then a short one, one short folders page, an inline empty. */
    private suspend fun standardAnswer(request: HttpRequestData): String {
        val path = request.url.encodedPath
        trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to drainBody(request.body))
        return when {
            path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "files" ->
                when (request.url.parameters["offset"]) {
                    "0" -> page((1..50).joinToString(",") { fileRow("file-$it", it * 1000L, "2026-11-06T10:00:00.000Z", plainName = "f$it.bin") })
                    "50" -> page((51..60).joinToString(",") { fileRow("file-$it", it * 1000L, "2026-11-06T10:00:00.000Z") })
                    else -> fail("unexpected files offset ${request.url.parameters["offset"]}")
                }
            path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "folders" ->
                page(folderRow("folder-1", "Old folder"), folderRow("folder-2", "Newer folder"), folderRow("folder-3", "Third"))
            request.method == HttpMethod.Delete && path.endsWith("/storage/trash/all") ->
                """{"message":"Trash emptied successfully","status":"completed"}"""
            else -> fail("unexpected request: ${request.method.value} $path")
        }
    }

    private fun providerOn(answer: suspend (HttpRequestData) -> String): InternxtProvider =
        internxtProviderOn(
            MockEngine { request ->
                respond(answer(request), HttpStatusCode.OK, headers = headersOf(HttpHeaders.ContentType, "application/json"))
            },
        )

    private fun buildProvider(): InternxtProvider = providerOn { standardAnswer(it) }

    @Test
    fun `listTrash walks files then folders until a short page and maps the rows`() =
        runTest {
            val provider = buildProvider()
            val items = provider.listTrash().served()
            assertEquals(63, items.size, "50 + 10 files and 3 folders")
            val first = items[0]
            assertEquals("file-1", first.id)
            assertEquals(false, first.isFolder)
            assertEquals("f1.bin", first.name, "plainName plus the row's own extension")
            assertEquals(1000L, first.sizeBytes)
            assertEquals(Instant.parse("2026-11-06T10:00:00.000Z").toEpochMilli(), first.deletedAtMs, "the trashing time, parsed to the epoch millisecond")
            val unnamed = items[50] // the first row of the second files page, no plainName on the wire
            assertEquals("file-51", unnamed.id)
            assertEquals("enc-file-51.bin", unnamed.name, "the encrypted name plus the extension is the fallback when plainName is absent")
            val folder = items.last()
            assertEquals("folder-3", folder.id)
            assertEquals(true, folder.isFolder)
            assertEquals("Third", folder.name, "folder names carry no extension")
            assertNull(folder.sizeBytes, "the server reports no size for folders")
            assertEquals(
                Instant.parse("2026-11-05T09:00:00.000Z").toEpochMilli(),
                folder.deletedAtMs,
                "no deletedAt on the folder row: the updated time stands in",
            )
            // The walk: the files type paged twice, the folders type once, both rooted.
            assertEquals(
                listOf(
                    "GET /drive/storage/trash/paginated?limit=50&offset=0&type=files&root=true",
                    "GET /drive/storage/trash/paginated?limit=50&offset=50&type=files&root=true",
                    "GET /drive/storage/trash/paginated?limit=50&offset=0&type=folders&root=true",
                ),
                trashRequests.map { it.first },
            )
        }

    @Test
    fun `a file's listed name is plainName plus its type as the extension`() =
        runTest {
            val provider = providerOn { request ->
                val path = request.url.encodedPath
                trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to drainBody(request.body))
                when {
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "files" ->
                        page(
                            fileRow("file-1", 123, "2026-11-06T10:00:00.000Z", plainName = "report", type = "pdf"),
                            fileRow("file-2", 5, "2026-11-06T10:00:00.000Z", plainName = "a.txt", type = "txt"),
                            fileRow("file-3", 7, "2026-11-06T10:00:00.000Z", plainName = "noext"),
                        )
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "folders" -> page()
                    else -> fail("unexpected request: ${request.method.value} $path")
                }
            }
            val items = provider.listTrash().served()
            assertEquals("report.pdf", items[0].name, "the extension the server stores apart is joined back")
            assertEquals("a.txt", items[1].name, "a plainName that already ends in the type is not doubled")
            assertEquals("noext.bin", items[2].name, "a row without plainName still gets the extension over the encrypted name")
        }

    @Test
    fun `the listing walks a finite trash of any size to completion`() =
        runTest {
            val total = 20_001L
            val provider = providerOn { request ->
                val path = request.url.encodedPath
                trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to drainBody(request.body))
                when {
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "files" -> {
                        val offset = request.url.parameters["offset"]!!.toLong()
                        val from = offset
                        val to = minOf(offset + 50, total)
                        page((from until to).joinToString(",") { i ->
                            val name = if (i == 0L || i == total - 1) "dup" else "n$i"
                            fileRow("u-$i", i, "2026-11-06T10:00:00.000Z", plainName = name)
                        })
                    }
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "folders" -> page()
                    else -> fail("unexpected request: ${request.method.value} $path")
                }
            }
            val items = provider.listTrash().served()
            assertEquals(total.toInt(), items.size, "a finite trash is answered whole, past any round number")
            assertEquals(2, items.count { it.name == "dup.bin" }, "both same-named entries are in the answer (name = plainName + extension), so an ambiguous --path is refused")
        }

    @Test
    fun `a server that repeats a page is an error, not a partial answer`() =
        runTest {
            val provider = providerOn { request ->
                val path = request.url.encodedPath
                trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to drainBody(request.body))
                when {
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "files" ->
                        page((1..50).joinToString(",") { fileRow("file-$it", it * 1000L, "2026-11-06T10:00:00.000Z", plainName = "f$it.bin") })
                    path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "folders" -> page()
                    else -> fail("unexpected request: ${request.method.value} $path")
                }
            }
            try {
                provider.listTrash().served()
                fail("expected ProviderException")
            } catch (e: ProviderException) {
                assertTrue(e.message!!.contains("repeats itself"), "actual: ${e.message}")
            }
        }

    @Test
    fun `emptyTrash reports the inline deletion as completed`() =
        runTest {
            assertEquals(TrashEmptyOutcome.Completed, buildProvider().emptyTrash().served())
        }

    @Test
    fun `emptyTrash keeps the server's queued answer truthful`() =
        runTest {
            val provider = providerOn { request ->
                val path = request.url.encodedPath
                trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to drainBody(request.body))
                when {
                    path.endsWith("/storage/trash/all") -> """{"message":"Empty trash operation started","status":"processing"}"""
                    else -> fail("unexpected request: ${request.method.value} $path")
                }
            }
            assertEquals(TrashEmptyOutcome.Queued, provider.emptyTrash().served(), "an enqueued deletion is not a completion")
        }

    /**
     * A trash the selective purge runs against: the listing pages what [files]/[folders] hold at the moment it is asked,
     * `DELETE /storage/trash` answers the next of [deleteStatuses] (202, the server's answer, when they run out) and removes
     * the items it names on a 2xx, or on a status in [commitsOn] (an origin that committed behind a gateway error). Like the
     * server (drive-server-wip `TrashUseCases.deleteItems`), it deletes a request in chunks of 10, not atomically: on any
     * other failure it first removes the next of [chunksBeforeFailure] chunks (none when they run out), in body order.
     * [onDelete] runs before the answer, with the number of the delete: the seam for an item restored while a request is in
     * flight.
     */
    private inner class PurgeTrash(
        val files: MutableSet<String> = mutableSetOf("file-1", "file-2", "file-3"),
        val folders: MutableSet<String> = mutableSetOf("folder-1"),
        val deleteStatuses: ArrayDeque<Int> = ArrayDeque(),
        val commitsOn: Set<Int> = emptySet(),
        val chunksBeforeFailure: ArrayDeque<Int> = ArrayDeque(),
        val onDelete: PurgeTrash.(Int) -> Unit = {},
    ) {
        val deletes = mutableListOf<String>()

        fun provider(): InternxtProvider =
            internxtProviderOn(
                MockEngine { request ->
                    val path = request.url.encodedPath
                    val body = drainBody(request.body)
                    trashRequests.add("${request.method.value} $path?${request.url.encodedQuery}" to body)
                    val offset = request.url.parameters["offset"]?.toInt() ?: 0
                    val (status, text) =
                        when {
                            path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "files" ->
                                200 to page(*files.sorted().drop(offset).take(50).map { fileRow(it, 1, "2026-11-06T10:00:00.000Z", plainName = it) }.toTypedArray())
                            path.endsWith("/storage/trash/paginated") && request.url.parameters["type"] == "folders" ->
                                200 to page(*folders.sorted().drop(offset).take(50).map { folderRow(it, it) }.toTypedArray())
                            request.method == HttpMethod.Delete && path == "/drive/storage/trash" -> {
                                deletes.add(body)
                                val status = deleteStatuses.removeFirstOrNull() ?: 202
                                onDelete(this@PurgeTrash, deletes.size)
                                val committed = status in 200..299 || status in commitsOn
                                removeNamedIn(body, if (committed) Int.MAX_VALUE else 10 * (chunksBeforeFailure.removeFirstOrNull() ?: 0))
                                status to if (status in 200..299) "" else """{"statusCode":$status,"message":"x"}"""
                            }
                            else -> fail("unexpected request: ${request.method.value} $path")
                        }
                    respond(text, HttpStatusCode.fromValue(status), headers = headersOf(HttpHeaders.ContentType, "application/json"))
                },
            )

        private fun removeNamedIn(body: String, limit: Int) {
            for (item in Json.parseToJsonElement(body).jsonObject["items"]!!.jsonArray.take(limit)) {
                val uuid = item.jsonObject["uuid"]!!.jsonPrimitive.content
                if (item.jsonObject["type"]!!.jsonPrimitive.content == "folder") folders.remove(uuid) else files.remove(uuid)
            }
        }

        // The requests in order: a whole listing walk as one "list" (it starts at the files' first page), a delete as "delete".
        fun sequence(): List<String> =
            trashRequests.map { it.first }.mapNotNull { request ->
                when {
                    request.startsWith("DELETE") -> "delete"
                    "offset=0&type=files" in request -> "list"
                    else -> null
                }
            }
    }

    private fun itemsBody(vararg items: Pair<String, String>): String =
        """{"items":[${items.joinToString(",") { (uuid, type) -> """{"uuid":"$uuid","type":"$type"}""" }}]}"""

    @Test
    fun `a selective purge lists the trash afresh and deletes the requested items that are all still there`() =
        runTest {
            val trash = PurgeTrash()
            val provider = trash.provider()
            val requested = provider.listTrash().served().filter { it.id in setOf("file-1", "file-3", "folder-1") }
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete"), trash.sequence(), "a fresh listing right before the one delete")
            assertEquals(listOf(itemsBody("file-1" to "file", "file-3" to "file", "folder-1" to "folder")), trash.deletes)
            assertEquals(listOf("file-1", "file-3", "folder-1"), outcome.purged.map { it.id })
            assertTrue(outcome.skipped.isEmpty())
            assertEquals(setOf("file-2"), trash.files, "only the requested items are gone")
            assertTrue(trash.folders.isEmpty())
        }

    @Test
    fun `an item restored after the caller's listing is skipped, not deleted, and the others are purged`() =
        runTest {
            val trash = PurgeTrash()
            val provider = trash.provider()
            val requested = provider.listTrash().served() // the caller's listing; the user then restores file-2 (the confirmation wait)
            trash.files.remove("file-2")
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete"), trash.sequence())
            assertEquals(listOf(itemsBody("file-1" to "file", "file-3" to "file", "folder-1" to "folder")), trash.deletes, "file-2 is not on the wire")
            assertEquals(listOf("file-1", "file-3", "folder-1"), outcome.purged.map { it.id })
            assertEquals(listOf("file-2"), outcome.skipped.map { it.id })
        }

    @Test
    fun `an item is matched by its kind too, so a folder of a uuid does not purge the file of that uuid`() =
        runTest {
            val trash = PurgeTrash(files = mutableSetOf("same"), folders = mutableSetOf())
            val outcome = trash.provider().purgeTrash(listOf(TrashItem(id = "same", isFolder = true, name = "same"))).served()
            assertTrue(trash.deletes.isEmpty(), "no folder of that uuid is in the trash: nothing is sent")
            assertEquals(listOf("same"), outcome.skipped.map { it.id })
            assertEquals(setOf("same"), trash.files)
        }

    @Test
    fun `when none of the requested items is still in the trash no delete is sent`() =
        runTest {
            val trash = PurgeTrash()
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trash.files.clear()
            trash.folders.clear()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list"), trash.sequence(), "the fresh listing only")
            assertTrue(trash.deletes.isEmpty())
            assertTrue(outcome.purged.isEmpty())
            assertEquals(4, outcome.skipped.size)
        }

    @Test
    fun `a refused delete is sent again only after a fresh listing, without what left the trash meanwhile`() =
        runTest {
            // 503: the server did not act; the user restores file-2 while the purge waits to try again.
            val trash = PurgeTrash(deleteStatuses = ArrayDeque(listOf(503)), onDelete = { if (it == 1) files.remove("file-2") })
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete", "list", "delete"), trash.sequence(), "a listing before each delete")
            assertEquals(
                listOf(
                    itemsBody("file-1" to "file", "file-2" to "file", "file-3" to "file", "folder-1" to "folder"),
                    itemsBody("file-1" to "file", "file-3" to "file", "folder-1" to "folder"),
                ),
                trash.deletes,
                "the restored file-2 is not sent again",
            )
            assertEquals(listOf("file-2"), outcome.skipped.map { it.id })
            assertEquals(setOf("file-1", "file-3", "folder-1"), outcome.purged.map { it.id }.toSet())
        }

    @Test
    fun `a 5xx whose origin committed is not sent again, the fresh listing shows the items gone`() =
        runTest {
            val trash = PurgeTrash(deleteStatuses = ArrayDeque(listOf(500)), commitsOn = setOf(500))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete", "list"), trash.sequence(), "no second delete: nothing requested is left in the trash")
            assertEquals(4, outcome.purged.size, "gone after our own ambiguous attempt: counted as purged")
            assertTrue(outcome.skipped.isEmpty())
        }

    @Test
    fun `a delete that keeps failing stops after three attempts, each behind its own listing`() =
        runTest {
            val trash = PurgeTrash(deleteStatuses = ArrayDeque(listOf(500, 502, 504)))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val e = assertFailsWith<InternxtApiException> { provider.purgeTrash(requested).served() }
            assertEquals(504, e.statusCode)
            assertEquals(
                listOf("list", "delete", "list", "delete", "list", "delete", "list"),
                trash.sequence(),
                "the last ambiguous answer is followed by one more listing, never by a fourth delete",
            )
        }

    @Test
    fun `a last ambiguous attempt whose origin committed is a success, the closing listing shows the items gone`() =
        runTest {
            val trash = PurgeTrash(deleteStatuses = ArrayDeque(listOf(500, 502, 504)), commitsOn = setOf(504))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete", "list", "delete", "list", "delete", "list"), trash.sequence())
            assertEquals(4, outcome.purged.size, "gone after our own last ambiguous attempt: counted as purged")
            assertTrue(outcome.skipped.isEmpty())
        }

    @Test
    fun `a 5xx after some chunks of 10 committed re-sends only the items still in the trash`() =
        runTest {
            // The server deletes the 25 items in chunks of 10; two chunks commit, then the origin fails.
            val names = (1..25).map { "f-%02d".format(it) }
            val trash = PurgeTrash(files = names.toMutableSet(), folders = mutableSetOf(), deleteStatuses = ArrayDeque(listOf(500)), chunksBeforeFailure = ArrayDeque(listOf(2)))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(listOf("list", "delete", "list", "delete"), trash.sequence())
            assertEquals(itemsBody(*names.drop(20).map { it to "file" }.toTypedArray()), trash.deletes[1], "only the 5 left are sent again")
            assertEquals(names.toSet(), outcome.purged.map { it.id }.toSet(), "the 20 gone after our ambiguous attempt count as purged")
            assertTrue(outcome.skipped.isEmpty())
            assertTrue(trash.files.isEmpty())
        }

    @Test
    fun `a call that fails after the last ambiguous attempt names the items its chunks did purge`() =
        runTest {
            val names = (1..25).map { "f-%02d".format(it) }
            val trash =
                PurgeTrash(
                    files = names.toMutableSet(),
                    folders = mutableSetOf(),
                    deleteStatuses = ArrayDeque(listOf(500, 500, 500)),
                    chunksBeforeFailure = ArrayDeque(listOf(1, 1, 0)),
                )
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val e = assertFailsWith<ProviderException> { provider.purgeTrash(requested).served() }
            assertEquals(listOf("list", "delete", "list", "delete", "list", "delete", "list"), trash.sequence())
            assertTrue(e.message!!.startsWith("20 of 25 item(s) were purged before the failure: "), e.message)
            assertEquals(500, e.httpStatus)
            assertEquals(names.drop(20).toSet(), trash.files)
        }

    @Test
    fun `a failure after a successful call of 50 says how many were purged before it`() =
        runTest {
            val trash = PurgeTrash(files = (1..60).map { "f-%02d".format(it) }.toMutableSet(), folders = mutableSetOf(), deleteStatuses = ArrayDeque(listOf(202, 400)))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val e = assertFailsWith<ProviderException> { provider.purgeTrash(requested).served() }
            assertEquals(listOf("list", "delete", "list", "delete"), trash.sequence())
            assertTrue(e.message!!.startsWith("50 of 60 item(s) were purged before the failure: API error: 400"), e.message)
            assertEquals(400, e.httpStatus, "the failure's status stays readable")
            assertEquals(10, trash.files.size)
        }

    @Test
    fun `a delete refused for a reason that is not transient is not sent again`() =
        runTest {
            val trash = PurgeTrash(deleteStatuses = ArrayDeque(listOf(400)))
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val e = assertFailsWith<InternxtApiException> { provider.purgeTrash(requested).served() }
            assertEquals(400, e.statusCode)
            assertEquals(listOf("list", "delete"), trash.sequence())
        }

    @Test
    fun `a purge of more than the server's cap goes in calls of 50, each behind its own listing`() =
        runTest {
            val trash = PurgeTrash(files = (1..60).map { "f-%02d".format(it) }.toMutableSet(), folders = mutableSetOf())
            val provider = trash.provider()
            val requested = provider.listTrash().served()
            trashRequests.clear()
            val outcome = provider.purgeTrash(requested).served()
            assertEquals(60, outcome.purged.size)
            assertEquals(listOf(50, 10), trash.deletes.map { Json.parseToJsonElement(it).jsonObject["items"]!!.jsonArray.size })
            assertEquals(listOf("list", "delete", "list", "delete"), trash.sequence())
            assertTrue(trash.files.isEmpty())
        }

    @Test
    fun `the provider declares the remote-trash capability`() {
        assertTrue(internxtProviderOn(MockEngine { respond("{}", HttpStatusCode.OK) }).capabilities().any { it is org.krost.unidrive.Capability.RemoteTrash })
    }

    private suspend fun drainBody(content: OutgoingContent): String =
        when {
            content is io.ktor.http.content.TextContent -> content.text
            content is io.ktor.http.content.ByteArrayContent -> content.bytes().decodeToString()
            content is io.ktor.http.content.OutgoingContent.ReadChannelContent -> content.readFrom().toByteArray().decodeToString()
            // The bodyless GETs carry no length at all (ktor 3's no-content type).
            content.contentLength == null || content.contentLength == 0L -> ""
            else -> fail("unexpected outgoing content: $content")
        }
}
