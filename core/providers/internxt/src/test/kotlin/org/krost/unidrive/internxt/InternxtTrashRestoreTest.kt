package org.krost.unidrive.internxt

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.TextContent
import io.ktor.http.headersOf
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.Capability
import org.krost.unidrive.TrashRestoreOutcome
import org.krost.unidrive.restoreTrashItem
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.served

/**
 * #664: a restore from the Internxt trash is a move out of it to the folder the item was trashed from, with the answers the
 * live discovery measured (docs/dev/research/664-internxt-trash-restore.md, "Observed live"): 409 a taken name, 404 a
 * trashed destination, 422 an item deleted for good. The fake below keeps one row per item with its parent and status,
 * lists the trashed ones in the trash and moves a row on a PATCH, as the server does: trashing a folder marks only the
 * folder's own row, so its content comes back with it.
 */
class InternxtTrashRestoreTest {
    private data class Row(
        val uuid: String,
        val name: String,
        val folder: Boolean,
        var parent: String?,
        var status: String,
    )

    private val rows = LinkedHashMap<String, Row>()
    private val patches = CopyOnWriteArrayList<String>()
    private var patchAnswer: HttpStatusCode? = null
    private val metaLookups = CopyOnWriteArrayList<String>()
    private val failingMeta = HashSet<String>()

    private fun add(
        uuid: String,
        name: String,
        folder: Boolean,
        parent: String?,
        status: String = "EXISTS",
    ) {
        rows[uuid] = Row(uuid, name, folder, parent, status)
    }

    // Root "root" holds Docs; Docs holds Projects (trashed) with its content, which trashing did not touch.
    private fun seedTrashedFolderWithContent() {
        add("docs", "Docs", true, "root")
        add("projects", "Projects", true, "docs", status = "TRASHED")
        add("plan", "plan", false, "projects")
        add("sub", "Sub", true, "projects")
    }

    private fun trashJson(row: Row): String {
        val parent = rows[row.parent]
        val parentJson =
            when {
                row.parent == null -> ""
                row.parent == "root" -> ""","parent":{"uuid":"root","plainName":null,"status":"EXISTS"}"""
                parent == null -> ""
                else -> ""","parent":{"uuid":"${parent.uuid}","plainName":"${parent.name}","status":"${parent.status}"}"""
            }
        val type = if (row.folder) "" else ""","type":"txt""""
        return """{"uuid":"${row.uuid}","plainName":"${row.name}"$type,"status":"TRASHED"$parentJson}"""
    }

    private fun folderMetaJson(row: Row): String =
        """{"uuid":"${row.uuid}","plainName":"${row.name}","parentUuid":${row.parent?.let { "\"$it\"" } ?: "null"},"status":"${row.status}"}"""

    private fun provider(): InternxtProvider =
        internxtProviderOn(
            MockEngine { request ->
                val path = request.url.encodedPath
                val json = headersOf(HttpHeaders.ContentType, "application/json")
                when {
                    path.endsWith("/storage/trash/paginated") -> {
                        val folders = request.url.parameters["type"] == "folders"
                        val listed = rows.values.filter { it.status == "TRASHED" && it.folder == folders }
                        respond("""{"result":[${listed.joinToString(",") { trashJson(it) }}]}""", HttpStatusCode.OK, json)
                    }
                    request.method == HttpMethod.Patch -> {
                        val uuid = path.substringAfterLast('/')
                        val destination =
                            Json.parseToJsonElement((request.body as TextContent).text).jsonObject.getValue("destinationFolder").jsonPrimitive.content
                        patches += "${if (path.contains("/folders/")) "folder" else "file"} $uuid -> $destination"
                        patchAnswer?.let { return@MockEngine respond("""{"statusCode":${it.value}}""", it, json) }
                        val row = rows.getValue(uuid)
                        row.parent = destination
                        row.status = "EXISTS"
                        respond(if (row.folder) folderMetaJson(row) else """{"uuid":"$uuid","folderUuid":"$destination","status":"EXISTS"}""", HttpStatusCode.OK, json)
                    }
                    request.method == HttpMethod.Get && path.endsWith("/meta") -> {
                        val metaUuid = path.removeSuffix("/meta").substringAfterLast('/')
                        metaLookups += metaUuid
                        if (metaUuid in failingMeta) error("meta of $metaUuid fails")
                        val row = rows.getValue(metaUuid)
                        respond(folderMetaJson(row), HttpStatusCode.OK, json)
                    }
                    else -> error("unexpected request: ${request.method.value} $path")
                }
            },
        )

    @Test
    fun `a trashed folder restored by id is back at its original path with its content`() =
        runTest {
            seedTrashedFolderWithContent()
            val provider = provider()

            val outcome = restoreTrashItem(provider, "projects")

            assertEquals(TrashRestoreOutcome.Restored("/Docs/Projects"), outcome)
            assertEquals(listOf("folder projects -> docs"), patches, "one move, to the folder it was trashed from")
            assertEquals("EXISTS" to "docs", rows.getValue("projects").let { it.status to it.parent })
            assertTrue(rows.filterKeys { it in setOf("plan", "sub") }.values.all { it.status == "EXISTS" && it.parent?.let(rows::get)?.status == "EXISTS" }, "the content is live under it again")
            assertTrue(provider.listTrash().served().none { it.id == "projects" }, "the folder left the trash")
        }

    @Test
    fun `a file restored by id goes back to its folder`() =
        runTest {
            add("docs", "Docs", true, "root")
            add("note", "note", false, "docs", status = "TRASHED")

            assertEquals(TrashRestoreOutcome.Restored("/Docs/note.txt"), restoreTrashItem(provider(), "note"))
            assertEquals(listOf("file note -> docs"), patches)
        }

    @Test
    fun `a restore whose parent is trashed is refused parent_gone without a call`() =
        runTest {
            add("docs", "Docs", true, "root", status = "TRASHED")
            add("projects", "Projects", true, "docs", status = "TRASHED")

            assertEquals(TrashRestoreOutcome.ParentGone, restoreTrashItem(provider(), "projects"))
            assertTrue(patches.isEmpty(), "no move into a trashed folder is sent")
            assertEquals("TRASHED", rows.getValue("projects").status)
        }

    @Test
    fun `a trash row without a parent is refused parent_gone and never guessed a place`() =
        runTest {
            add("orphan", "Orphan", true, null, status = "TRASHED")

            assertEquals(TrashRestoreOutcome.ParentGone, restoreTrashItem(provider(), "orphan"))
            assertTrue(patches.isEmpty())
        }

    @Test
    fun `a parent trashed between the listing and the move answers parent_gone`() =
        runTest {
            seedTrashedFolderWithContent()
            patchAnswer = HttpStatusCode.NotFound

            assertEquals(TrashRestoreOutcome.ParentGone, restoreTrashItem(provider(), "projects"))
        }

    @Test
    fun `a name taken in the original folder is refused name_taken`() =
        runTest {
            seedTrashedFolderWithContent()
            patchAnswer = HttpStatusCode.Conflict

            assertEquals(TrashRestoreOutcome.NameTaken, restoreTrashItem(provider(), "projects"))
        }

    @Test
    fun `an item deleted for good between the listing and the move is not_in_trash`() =
        runTest {
            seedTrashedFolderWithContent()
            patchAnswer = HttpStatusCode.UnprocessableEntity

            assertEquals(TrashRestoreOutcome.NotInTrash, restoreTrashItem(provider(), "projects"))
        }

    @Test
    fun `an id the trash does not hold is refused not_in_trash without a call`() =
        runTest {
            seedTrashedFolderWithContent()

            assertEquals(TrashRestoreOutcome.NotInTrash, restoreTrashItem(provider(), "docs"), "a live folder is not in the trash")
            assertEquals(TrashRestoreOutcome.NotInTrash, restoreTrashItem(provider(), "nope"))
            assertTrue(patches.isEmpty(), "a live item's move would be answered 409, the word of a taken name")
        }

    @Test
    fun `a restored folder is no longer held as one this provider trashed`() =
        runTest {
            seedTrashedFolderWithContent()
            val provider = provider()
            provider.api.trashedFolders.remember("projects")

            restoreTrashItem(provider, "projects")

            assertFalse(provider.api.trashedFolders.contains("projects"), "a path walk must not wait out a folder that is live again")
        }

    @Test
    fun `failed root lookup after the move leaves a successful restore`() =
        runTest {
            seedTrashedFolderWithContent()
            val provider = provider()
            val item = provider.listTrash().served().single { it.id == "projects" }
            val outcome = restoreInternxtTrashItem(provider.api, item) { error("root lookup failed") }
            assertEquals(TrashRestoreOutcome.Restored(null), outcome)
            assertEquals(listOf("folder projects -> docs"), patches)
        }

    @Test
    fun `cancellation_during_the_path_lookup_after_the_move_is_not_swallowed`() =
        runTest {
            seedTrashedFolderWithContent()
            val provider = provider()
            val item = provider.listTrash().served().single { it.id == "projects" }
            assertFailsWith<CancellationException> { restoreInternxtTrashItem(provider.api, item) { throw CancellationException("cancelled") } }
        }

    @Test
    fun `the provider declares the restore capability`() {
        assertTrue(Capability.RemoteTrashRestore in provider().capabilities())
    }

    @Test
    fun `resolveTrashPaths names the folder each item was trashed from, one lookup per folder`() =
        runTest {
            seedTrashedFolderWithContent()
            add("top", "top", false, "root", status = "TRASHED")
            add("note", "note", false, "docs", status = "TRASHED")
            val provider = provider()

            val resolved = provider.resolveTrashPaths(provider.listTrash().served()).associate { it.id to it.originalPath }

            assertEquals("/Docs/Projects" to "/Docs/note.txt", resolved["projects"] to resolved["note"])
            assertEquals("/top.txt", resolved["top"], "an item of the drive's top is at the root")
            assertTrue(provider.listTrash().served().all { it.originalPath == null }, "the plain listing stays without paths")
        }

    @Test
    fun `an item whose folder cannot be read keeps no path`() =
        runTest {
            add("note", "note", false, "ghost", status = "TRASHED")
            val provider = provider()
            val item = provider.listTrash().served().single()

            val resolved = resolveInternxtTrashPaths(provider.api, listOf(item)) { "root" }

            assertEquals(listOf(item), resolved)
        }

    @Test
    fun `many trashed files under one parent whose lookup throws cost exactly one lookup`() =
        runTest {
            add("ghost", "Ghost", true, "root")
            failingMeta += "ghost"
            repeat(5) { add("note$it", "note$it", false, "ghost", status = "TRASHED") }
            val provider = provider()
            val items = provider.listTrash().served()

            val resolved = resolveInternxtTrashPaths(provider.api, items) { "root" }

            assertEquals(items, resolved)
            assertEquals(1, metaLookups.count { it == "ghost" }, "the failed parent was asked for once")
        }
}
