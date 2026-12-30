package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.ViewKind
import org.krost.unidrive.ViewRef
import org.krost.unidrive.engine.BackupsNamespace
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewSpec
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.text.Normalizer
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1717: a page of `hydration.list` reads a page, not the folder, and no reply changes by a byte.
 * The reference is [WholeFolder], which lists the whole folder for every page. One named test per invariant: if one is
 * removed or loosened, that invariant regresses silently.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class HydrationListPageReadTest {
    private val base: Path = TestScratch.directory("ud-1717-page")
    private val db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
    private val provider = MinimalFakeProvider()
    private val uploads = TestUploadScope()
    private val hydration =
        HydrationImpl(
            testHost(provider = provider, db = db, syncRoot = Files.createDirectories(base.resolve("root")), cacheRoot = base.resolve("cache"), cacheKey = "p"),
            db,
            recoveryUploadScope = uploads.scope,
        )

    @AfterTest
    fun close() {
        try {
            uploads.drain()
        } finally {
            db.close()
            base.toFile().deleteRecursively()
        }
    }

    private class WholeFolder(private val real: Hydration) : Hydration by real {
        override suspend fun list(prefix: String, window: ListWindow?): ListResult = real.list(prefix)
    }

    private class Counting(private val real: Hydration) : Hydration by real {
        var rows = 0

        override suspend fun list(prefix: String, window: ListWindow?): ListResult =
            real.list(prefix, window).also { rows += (it as ListResult.Ok).entries.size }
    }

    private fun handler(h: Hydration) = HydrationIpcHandler(h, handleIdRun = "0123456789ab")

    private fun request(prefix: String, limit: Int?, cursor: String?) =
        listOfNotNull("\"verb\":\"hydration.list\"", "\"prefix\":\"$prefix\"", limit?.let { "\"limit\":$it" }, cursor?.let { "\"cursor\":\"$it\"" })
            .joinToString(",", "{", "}")

    private fun json(reply: String): JsonObject = Json.parseToJsonElement(reply).jsonObject

    private fun paths(reply: String) = json(reply).getValue("entries").jsonArray.map { it.jsonObject.getValue("path").jsonPrimitive.content }

    private fun cursorOf(reply: String) = json(reply)["next_cursor"]?.jsonPrimitive?.content

    private suspend fun walk(h: Hydration, prefix: String, limit: Int, between: () -> Unit = {}): List<String> {
        val handler = handler(h)
        val pages = mutableListOf(handler.handle("c1", request(prefix, limit, null)))
        while (true) {
            val cursor = cursorOf(pages.last()) ?: return pages
            between()
            pages += handler.handle("c1", request(prefix, limit, cursor))
        }
    }

    // Every page equals the whole-folder way's, and the pages joined are the unpaged listing.
    private suspend fun assertPagesAsBefore(h: Hydration, prefix: String): List<String> {
        val unpaged = paths(handler(h).handle("c1", request(prefix, null, null)))
        for (limit in listOf(1, 2, 3, 7, 1000)) {
            val pages = walk(h, prefix, limit)
            assertEquals(walk(WholeFolder(h), prefix, limit), pages, "$prefix by $limit")
            assertEquals(unpaged.sorted(), pages.flatMap(::paths), "$prefix by $limit, joined")
        }
        return unpaged
    }

    private fun row(path: String, remoteId: String? = "r$path", isFolder: Boolean = false) =
        SyncEntry(
            path = path, remoteId = remoteId, remoteHash = null, remoteSize = 3L, remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
            localMtime = 1L, localSize = 1L, isFolder = isFolder, isPinned = false, isHydrated = false, lastSynced = Instant.parse("2026-03-28T12:00:00Z"),
        )

    private fun seed(folder: String, names: List<String>) =
        db.batch {
            db.upsertEntry(row(folder, isFolder = true))
            names.forEach { db.upsertEntry(row("$folder/$it")) }
        }

    @Test
    fun `the pages of a folder are byte for byte the whole-folder way's, for plain, non-BMP, NFD and mixed-case names`() =
        runBlocking {
            CursorState(db).setDeltaCursor("c")
            val plain = listOf("b", "B", "a", "A.txt", "a-1", "a0", "a", "100%", "_x", "Zz", "zz", "~tmp", "\u00e4", "stra\u00dfe", "\u65e5\u672c")
            seed("/plain", plain)
            seed("/plain/a", listOf("deep1", "deep2")) // a subtree between two children
            seed("/nonbmp", plain + listOf("\uD83D\uDCC1", "\uD83D\uDCC1 2", "\uFF21", "\uE000", "\uFB01x", "a\uD83D\uDE00", "a\uFF5E"))
            seed("/nfd", listOf("a\u0308.txt", "o\u0308", "e\u0301", "e", "z").map { Normalizer.normalize(it, Normalizer.Form.NFD) })
            seed("/\uD83D\uDCC1", plain)
            for (folder in listOf("/plain", "/nonbmp", "/nfd", "/\uD83D\uDCC1", "/plain/", "/")) {
                assertTrue(assertPagesAsBefore(hydration, folder).isNotEmpty(), folder)
            }
        }

    @Test
    fun `a walk maps every row of the folder once, plus one per page`() =
        runBlocking {
            CursorState(db).setDeltaCursor("c")
            seed("/big", List(2_000) { "f%05d".format(it) })
            val counting = Counting(hydration)
            val pages = walk(counting, "/big", 100)
            assertEquals(20, pages.size)
            assertEquals(2_000, pages.sumOf { paths(it).size })
            assertTrue(counting.rows <= 2_000 + pages.size, "${counting.rows} rows mapped for 2000 entries in ${pages.size} pages")
        }

    @Test
    fun `rows created and deleted between pages move no unchanged row, and a folder deleted between pages ends the walk`() =
        runBlocking {
            CursorState(db).setDeltaCursor("c")
            val unchanged = List(30) { "k%02d".format(it) }
            seed("/d", unchanged + List(30) { "k%02d-old".format(it) })
            var step = 0
            val seen =
                walk(hydration, "/d", 4) {
                    db.upsertEntry(row("/d/a-new$step"))
                    db.upsertEntry(row("/d/k%02d-new".format(29 - step)))
                    db.deleteEntry("/d/k%02d-old".format(step))
                    step++
                }.flatMap(::paths)
            for (name in unchanged) assertEquals(1, seen.count { it == "/d/$name" }, "$name in $seen")
            assertEquals(seen.distinct(), seen)

            val first = handler(hydration).handle("c1", request("/d", 4, null))
            db.batch { db.listDirectChildren("/d").forEach { db.deleteEntry(it.path) } }
            val afterwards = handler(hydration).handle("c1", request("/d", 4, cursorOf(first)))
            assertEquals(emptyList(), paths(afterwards))
            assertNull(cursorOf(afterwards))
        }

    @Test
    fun `complete and listed_at of a page are the unpaged reply's, before and after the first scan`() =
        runBlocking {
            seed("/d", listOf("a", "b", "c"))
            fun coverage(reply: String) = json(reply).let { it["complete"] to it["listed_at_ms"] }
            for (complete in listOf("false", "true")) {
                if (complete == "true") CursorState(db).setDeltaCursor("c")
                val whole = handler(hydration).handle("c1", request("/d", null, null))
                assertEquals(complete, json(whole).getValue("complete").jsonPrimitive.content)
                for (page in walk(hydration, "/d", 2)) assertEquals(coverage(whole), coverage(page))
            }
        }

    @Test
    fun `a page that cannot be read is refused as the whole listing is`() =
        runBlocking {
            CursorState(db).setDeltaCursor("c")
            seed("/d", listOf("a", "b", "c"))
            val cursor = cursorOf(handler(hydration).handle("c1", request("/d", 1, null)))
            db.close()
            val replies = listOf(hydration, WholeFolder(hydration)).map { handler(it).handle("c1", request("/d", 1, cursor)) }
            assertEquals("false", json(replies[0]).getValue("ok").jsonPrimitive.content)
            assertEquals(replies[1], replies[0])
        }

    @Test
    fun `rows that wait for their upload, upload now or are blocked keep their marks on a page`() =
        runTest {
            val env = HydrationTestEnv(recoveryUploadScope = this)
            env.stateDb.insertFolderEntry("/d")
            for (name in listOf("a", "c", "z")) env.stateDb.insertUnhydratedEntry("/d/$name", 5)
            env.stateDb.insertCreatedRow("/d/waiting")
            env.syncEngine.seedCacheContent("/d/waiting", "four")
            env.stateDb.insertHydratedEntry("/d/edited", 1)
            env.syncEngine.seedCacheContent("/d/edited", "a longer edit")
            env.hydration.stateDb.markNameBlocked("/d/waiting", "name_refused", sibling = null)
            val gate = CompletableDeferred<Unit>().also { env.providerForTest.uploadGate = it }
            assertIs<OpenResult.Ok>(env.hydration.openForWrite("c1", "h1", "/d/edited", env.syncEngine.resolveCachePath("/d/edited")))
            env.hydration.closeHandle("c1", "h1")
            runCurrent()

            assertPagesAsBefore(env.hydration, "/d")
            val rows = walk(env.hydration, "/d", 2).flatMap { json(it).getValue("entries").jsonArray }.map { it.jsonObject }
            val pending = rows.filter { it["pending_upload"]?.jsonPrimitive?.content == "true" }.map { it.getValue("path").jsonPrimitive.content }
            assertEquals(listOf("/d/edited", "/d/waiting"), pending)
            gate.complete(Unit)
            advanceUntilIdle()
        }

    @Test
    fun `the top level with view roots, the view folders, the trash and the backups page as before`() =
        runTest {
            val env = envWithEveryView()
            val roots = env.viewNamespaces.rootPaths().map { it.second }
            assertEquals(ViewKind.entries.size, roots.size)
            val top = assertPagesAsBefore(env.hydration, "/")
            assertTrue(top.containsAll(roots + listOf("/Docs", "/Trash", "/Backups")), "$top")
            for (root in roots) assertEquals(2, assertPagesAsBefore(env.hydration, root).size, root)
            assertEquals(3, assertPagesAsBefore(env.hydration, "${roots.first()}/Docs").size)
            assertEquals(2, assertPagesAsBefore(env.hydration, "/Trash").size)
            assertEquals(2, assertPagesAsBefore(env.hydration, "/Backups/Laptop").size)
        }

    private fun TestScope.envWithEveryView(): HydrationTestEnv {
        val env =
            HydrationTestEnv(
                recoveryUploadScope = this,
                trash = TrashNamespace(configuredName = "Trash", ignoreCase = false),
                backups = BackupsNamespace(enabled = true, ignoreCase = false),
                viewSpecs = ViewKind.entries.map { ViewSpec(it, limit = 10) },
            )
        env.stateDb.insertFolderEntry("/Docs", remoteId = "id-docs")
        for (name in listOf("a", "b", "c")) env.stateDb.insertUnhydratedEntry("/Docs/$name", 5)
        env.stateDb.insertUnhydratedEntry("/loose.txt", 5, remoteId = "id-loose")
        env.stateDb.insertFolderEntry("/Trash", remoteId = TrashNamespace.ROOT_ID)
        for (name in listOf("old1", "old2")) env.stateDb.insertUnhydratedEntry("/Trash/$name", 5)
        env.stateDb.insertFolderEntry("/Backups", remoteId = BackupsNamespace.ROOT_ID)
        env.stateDb.insertFolderEntry("/Backups/Laptop")
        for (name in listOf("x", "y")) env.stateDb.insertUnhydratedEntry("/Backups/Laptop/$name", 5)
        for (kind in ViewKind.entries) {
            env.providerForTest.viewAnswers[kind] = CapabilityResult.Success(listOf(ViewRef("id-docs", true), ViewRef("id-loose", false)))
        }
        return env
    }
}
