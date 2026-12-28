package org.krost.unidrive.cli

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.TrashItem
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#664: the `trash.list` verb lists the provider's own trash by the path the items were trashed from: the
 * prefix matches by path segment, a page is bounded and keyed on (path, id), a provider without a trash refuses typed.
 */
class TrashListRpcHandlerTest {
    private class Provider(
        val items: List<TrashItem>,
        val listed: Boolean = true,
        val failure: Exception? = null,
    ) : CloudProvider {
        override val id = "fake"
        override val displayName = "Fake"
        override var isAuthenticated = true
        var pathLookups = 0

        override fun capabilities(): Set<Capability> = if (listed) setOf(Capability.RemoteTrash) else emptySet()

        // The listing carries no paths; resolveTrashPaths fills them in from a table, as a provider does by a lookup per folder.
        override suspend fun listTrash(): org.krost.unidrive.CapabilityResult<List<TrashItem>> = org.krost.unidrive.CapabilityResult.Success(failure?.let { throw it } ?: items.map { it.copy(originalPath = null) })

        override suspend fun resolveTrashPaths(items: List<TrashItem>): List<TrashItem> {
            pathLookups++
            val byId = this.items.associateBy { it.id }
            return items.map { it.copy(originalPath = byId[it.id]?.originalPath) }
        }

        override suspend fun authenticate() {}
        override suspend fun quota(): org.krost.unidrive.QuotaInfo = error("not used")
        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")
        override suspend fun getMetadata(path: String): CloudItem = error("not used")
        override suspend fun download(remotePath: String, destination: Path): Long = error("not used")
        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) = error("not used")
        override suspend fun createFolder(path: String): CloudItem = error("not used")
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: ScanContext?): DeltaPage = error("not used")
    }

    private fun item(
        id: String,
        path: String?,
        folder: Boolean = false,
        deletedAtMs: Long? = 1_700_000_000_000L,
        size: Long? = 10L,
        live: Boolean? = true,
    ) = TrashItem(id, folder, path?.substringAfterLast('/') ?: id, size, deletedAtMs, "p-$id", live, path)

    private val trash =
        listOf(
            item("a", "/Docs/a.txt"),
            item("b", "/Docs/sub/b.txt", size = null, deletedAtMs = null),
            item("c", "/Docs2/c.txt"),
            item("d", "/Docs", folder = true, live = false),
            item("e", "/Other/e.txt"),
            item("f", null),
        )

    private suspend fun ask(
        provider: CloudProvider,
        request: String,
    ): JsonObject = Json.parseToJsonElement(TrashListRpcHandler(provider).handle(request)).jsonObject

    private fun JsonObject.ids(): List<String> = getValue("items").jsonArray.map { it.jsonObject.getValue("id").jsonPrimitive.content }

    @Test
    fun `a prefix lists what was trashed from that folder or below, by path segment`() =
        runTest {
            val reply = ask(Provider(trash), """{"verb":"trash.list","prefix":"/Docs"}""")

            assertEquals("true", reply.getValue("ok").jsonPrimitive.content)
            assertEquals(listOf("d", "a", "b"), reply.ids(), "the folder itself, then its content in path order; /Docs2 is another folder")
            assertTrue(reply.getValue("next_cursor") is JsonNull)
        }

    @Test
    fun `an item carries its id, name, original path, deletion time and size`() =
        runTest {
            val first = ask(Provider(trash), """{"verb":"trash.list","prefix":"/Docs/sub"}""").getValue("items").jsonArray.single().jsonObject

            assertEquals("b", first.getValue("id").jsonPrimitive.content)
            assertEquals("b.txt", first.getValue("name").jsonPrimitive.content)
            assertEquals("/Docs/sub/b.txt", first.getValue("original_path").jsonPrimitive.content)
            assertTrue(first.getValue("deleted_at_ms") is JsonNull && first.getValue("size") is JsonNull, "what the provider does not report is null")
            assertEquals("false", first.getValue("is_folder").jsonPrimitive.content)
            assertEquals("true", first.getValue("parent_live").jsonPrimitive.content)
        }

    @Test
    fun `the root and a trailing slash name the folder as they should`() =
        runTest {
            assertEquals(listOf("d", "a", "b", "c", "e"), ask(Provider(trash), """{"verb":"trash.list","prefix":"/"}""").ids(), "every item whose path is known")
            assertEquals(listOf("d", "a", "b"), ask(Provider(trash), """{"verb":"trash.list","prefix":"/Docs/"}""").ids())
        }

    @Test
    fun `without a prefix every item is listed, also one whose path is unknown`() =
        runTest {
            assertEquals(listOf("f", "d", "a", "b", "c", "e"), ask(Provider(trash), """{"verb":"trash.list"}""").ids())
        }

    @Test
    fun `a prefix compares NFC-normalised`() =
        runTest {
            val decomposed = "/Café"
            val provider = Provider(listOf(item("n", "/Café/x.txt")))

            assertEquals(listOf("n"), ask(provider, """{"verb":"trash.list","prefix":"$decomposed"}""").ids())
        }

    @Test
    fun `a page is bounded and the next page continues after it without repeating or skipping`() =
        runTest {
            val provider = Provider(trash)
            val seen = ArrayList<String>()
            var cursor: String? = null
            var pages = 0
            do {
                val request = """{"verb":"trash.list","prefix":"/","limit":2${cursor?.let { ""","cursor":"$it"""" } ?: ""}}"""
                val reply = ask(provider, request)
                assertTrue(reply.ids().size <= 2, "a page holds at most the limit")
                seen += reply.ids()
                cursor = reply.getValue("next_cursor").takeIf { it !is JsonNull }?.jsonPrimitive?.content
                pages++
            } while (cursor != null)

            assertEquals(listOf("d", "a", "b", "c", "e"), seen)
            assertEquals(3, pages)
        }

    @Test
    fun `trash_list_answers_the_total_of_the_prefix_on_every_page`() =
        runTest {
            val provider = Provider(trash)
            val first = ask(provider, """{"verb":"trash.list","prefix":"/","limit":2}""")
            assertEquals("5", first.getValue("total").jsonPrimitive.content, "every item under the prefix, not the page")
            val cursor = first.getValue("next_cursor").jsonPrimitive.content
            val second = ask(provider, """{"verb":"trash.list","prefix":"/","limit":2,"cursor":"$cursor"}""")
            assertEquals("5", second.getValue("total").jsonPrimitive.content, "a later page answers the same total")
            assertEquals("3", ask(provider, """{"verb":"trash.list","prefix":"/Docs"}""").getValue("total").jsonPrimitive.content)
            assertEquals("6", ask(provider, """{"verb":"trash.list"}""").getValue("total").jsonPrimitive.content, "without a prefix: the whole trash")
            assertEquals("0", ask(provider, """{"verb":"trash.list","prefix":"/Elsewhere"}""").getValue("total").jsonPrimitive.content)
        }

    @Test
    fun `an item restored between two pages moves no other item`() =
        runTest {
            val first = ask(Provider(trash), """{"verb":"trash.list","prefix":"/","limit":2}""")
            val cursor = first.getValue("next_cursor").jsonPrimitive.content
            val afterRestore = Provider(trash.filterNot { it.id == "a" })

            val second = ask(afterRestore, """{"verb":"trash.list","prefix":"/","limit":2,"cursor":"$cursor"}""")

            assertEquals(listOf("b", "c"), second.ids())
        }

    @Test
    fun `a limit that is not a whole number in range is refused`() =
        runTest {
            for (limit in listOf("0", "-1", "1001", "\"5\"", "1.5", "true")) {
                assertEquals("invalid_limit", ask(Provider(trash), """{"verb":"trash.list","limit":$limit}""").getValue("error").jsonPrimitive.content, limit)
            }
        }

    @Test
    fun `a prefix that is not an absolute path is refused`() =
        runTest {
            for (prefix in listOf("\"Docs\"", "5", "[]")) {
                assertEquals("invalid_prefix", ask(Provider(trash), """{"verb":"trash.list","prefix":$prefix}""").getValue("error").jsonPrimitive.content, prefix)
            }
        }

    @Test
    fun `a cursor that was not handed out for this prefix is refused before the trash is read`() =
        runTest {
            val provider = Provider(trash)
            val cursor = ask(provider, """{"verb":"trash.list","prefix":"/","limit":1}""").getValue("next_cursor").jsonPrimitive.content
            provider.pathLookups = 0

            for (bad in listOf("garbage", "", cursor)) {
                val prefix = if (bad == cursor) "/Docs" else "/"
                assertEquals("invalid_cursor", ask(provider, """{"verb":"trash.list","prefix":"$prefix","cursor":"$bad"}""").getValue("error").jsonPrimitive.content, bad)
            }
            assertEquals(0, provider.pathLookups, "no path lookup for a refused request")
        }

    @Test
    fun `a provider with no trash of its own refuses typed`() =
        runTest {
            val reply = ask(Provider(trash, listed = false), """{"verb":"trash.list","prefix":"/Docs"}""")

            assertEquals("false", reply.getValue("ok").jsonPrimitive.content)
            assertEquals("unsupported", reply.getValue("error").jsonPrimitive.content)
        }

    @Test
    fun `a provider that fails answers provider_error with the redacted message`() =
        runTest {
            val reply = ask(Provider(trash, failure = ProviderException("listing failed at https://example.org/x?token=SECRET")), """{"verb":"trash.list"}""")

            assertEquals("provider_error", reply.getValue("error").jsonPrimitive.content)
            assertTrue("SECRET" !in reply.getValue("message").jsonPrimitive.content, "the query of a URL is not echoed")
        }

    @Test
    fun `an empty trash is an empty page`() =
        runTest {
            val reply = ask(Provider(emptyList()), """{"verb":"trash.list","prefix":"/Docs"}""")

            assertEquals(JsonArray(emptyList()), reply.getValue("items"))
            assertNull(reply["error"])
        }
}
