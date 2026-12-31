package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ViewKind
import org.krost.unidrive.engine.CursorState
import org.krost.unidrive.engine.TrashNamespace
import org.krost.unidrive.engine.ViewSpec
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** #1723: what a `view.invalidated` says about the rows it names, and when it stays the event it was. */
class ChangedRowsTest {
    private fun env(
        excludePatterns: List<String> = emptyList(),
        views: List<ViewSpec> = emptyList(),
        trash: TrashNamespace = TrashNamespace(ignoreCase = false),
    ) = HydrationTestEnv(excludePatterns = excludePatterns, viewSpecs = views, trash = trash).also { CursorState(it.hydration.stateDb).setDeltaCursor("c1") }

    private fun HydrationTestEnv.attach(event: HydrationEvent.ViewInvalidated) =
        ChangedRows(hydration).attachTo(event) as HydrationEvent.ViewInvalidated

    private fun changed(
        vararg paths: String,
        moved: List<Pair<String, String>> = emptyList(),
    ) = HydrationEvent.ViewInvalidated(paths.toList(), moved = moved.map { HydrationEvent.ViewInvalidated.Moved(it.first, it.second) }, namesRows = true)

    private suspend fun HydrationTestEnv.listed(prefix: String) = assertIs<ListResult.Ok>(hydration.list(prefix)).entries.associateBy { it.path }

    private fun wire(event: HydrationEvent) = Json.parseToJsonElement(serialiseHydrationEvent(event)).jsonObject

    @Test
    fun `a row in the event is the entry the list answers right after, whatever the state of the row`() =
        runTest {
            val env = env(excludePatterns = listOf("*.skip"))
            env.stateDb.insertFolderEntry("/d")
            env.stateDb.insertUnhydratedEntry("/d/cloud.txt", 5)
            env.stateDb.insertHydratedEntry("/d/here.txt", localSize = 7)
            env.stateDb.insertUnhydratedEntry("/d/new.txt", 0, remoteId = null)
            env.syncEngine.seedCacheContent("/d/new.txt", "not sent yet")
            env.stateDb.insertUnhydratedEntry("/d/x.skip", 3, remoteId = null)
            env.stateDb.insertUnhydratedEntry("/d/refused", 0, isFolder = true, remoteId = null)
            env.hydration.stateDb.markNameBlocked("/d/refused", "similar_name", null)
            env.stateDb.insertUnhydratedEntry("/d/refused/below.txt", 3, remoteId = null)
            val paths = listOf("/d", "/d/cloud.txt", "/d/here.txt", "/d/new.txt", "/d/x.skip", "/d/refused", "/d/refused/below.txt")

            val event = env.attach(changed(*paths.toTypedArray()))

            val listed = env.listed("/") + env.listed("/d") + env.listed("/d/refused")
            assertEquals(paths.map { listed.getValue(it) }, event.rows)
            assertEquals(emptyList(), event.gone)
            val listReply = Json.parseToJsonElement(serialiseListEntries(paths.map { listed.getValue(it) })).jsonObject
            assertEquals(listReply["entries"], wire(event)["rows"], "the same bytes shape as a hydration.list entry")
            assertTrue(event.rows.any { it.blocked != null } && event.rows.any { it.excluded } && event.rows.any { it.pendingUpload }, "the states are there: ${event.rows}")
        }

    @Test
    fun `a path without a row is gone`() {
        val env = env()
        env.stateDb.insertUnhydratedEntry("/a.txt", 5)

        val event = env.attach(changed("/a.txt", "/b.txt"))

        assertEquals(listOf("/a.txt"), event.rows.map { it.path })
        assertEquals(listOf("/b.txt"), event.gone)
        assertEquals(listOf("/a.txt", "/b.txt"), event.paths, "the paths stay as they were")
    }

    @Test
    fun `a folder that stands for what it holds gets no row, a file beside it does`() {
        val env = env()
        env.stateDb.insertFolderEntry("/d")
        env.stateDb.insertUnhydratedEntry("/d/back.txt", 5)

        val event = env.attach(HydrationEvent.ViewInvalidated(listOf("/d/back.txt", "/d", "/")))

        assertEquals(listOf("/d/back.txt"), event.rows.map { it.path })
        assertEquals(emptyList(), event.gone, "the root has no row and is not gone")
    }

    @Test
    fun `a renamed file has its row and its old path gone, a renamed folder is listed again`() {
        val env = env()
        env.stateDb.insertUnhydratedEntry("/new.txt", 5)
        env.stateDb.insertFolderEntry("/B")
        env.stateDb.insertUnhydratedEntry("/B/kept.txt", 5)

        val event = env.attach(changed("/old.txt", "/new.txt", "/A", "/B", moved = listOf("/old.txt" to "/new.txt", "/A" to "/B")))

        assertEquals(listOf("/new.txt"), event.rows.map { it.path })
        assertEquals(listOf("/old.txt"), event.gone)
    }

    @Test
    fun `rows of the trash folder are rows, read-only as listed`() =
        runTest {
            val trash = TrashNamespace(ignoreCase = false)
            val env = env(trash = trash)
            trash.place(listOf(CloudItem("t1", "old.txt", "/old.txt", 5, false, null, null, null, null, trashed = true))) { emptyList() }
            env.stateDb.insertFolderEntry("/Papierkorb")
            env.stateDb.insertUnhydratedEntry("/Papierkorb/old.txt", 5)

            val event = env.attach(changed("/Papierkorb", "/Papierkorb/old.txt"))

            assertEquals(listOf(env.listed("/").getValue("/Papierkorb"), env.listed("/Papierkorb").getValue("/Papierkorb/old.txt")), event.rows)
            assertTrue(event.rows.all { it.readOnly }, "${event.rows}")
        }

    @Test
    fun `a path in a view and an item that can move a view's root are listed again`() {
        val env = env(views = listOf(ViewSpec(ViewKind.RECENTS, limit = 10)))
        env.stateDb.insertUnhydratedEntry("/other.txt", 5)

        val asView = env.attach(changed("/Recents", "/Recents/x.txt", "/other.txt"))
        assertEquals(listOf("/other.txt"), asView.rows.map { it.path })
        assertEquals(emptyList(), asView.gone, "a view has no rows and is not gone")

        env.stateDb.insertFolderEntry("/Recents")
        env.viewNamespaces.invalidate()
        val taken = env.attach(changed("/Recents", "/other.txt"))
        assertEquals(listOf("/other.txt"), taken.rows.map { it.path }, "the view moved aside: the top level is listed again")
    }

    @Test
    fun `past the path cap the event is today's`() {
        val env = env()
        val paths = (0..ChangedRows.PATH_CAP).map { "/f$it.txt" }
        paths.forEach { env.stateDb.insertUnhydratedEntry(it, 5) }

        val over = changed(*paths.toTypedArray())
        assertSame(over, env.attach(over))
        assertEquals(setOf("event", "paths"), wire(over).keys)
        assertEquals(ChangedRows.PATH_CAP, env.attach(changed(*paths.drop(1).toTypedArray())).rows.size, "at the cap it carries them")
        val full = HydrationEvent.ViewInvalidated(emptyList(), full = true)
        assertSame(full, env.attach(full))
    }

    @Test
    fun `past the byte cap the event is today's, for rows and for gone paths`() {
        val env = env()
        val long = "n".repeat(700)
        val paths = (1..20).map { "/$it$long" }
        paths.forEach { env.stateDb.insertUnhydratedEntry(it, 5) }

        val rows = changed(*paths.toTypedArray())
        assertSame(rows, env.attach(rows))
        val gone = changed(*(1..30).map { "/gone$it$long" }.toTypedArray())
        assertSame(gone, env.attach(gone))
    }

    @Test
    fun `the byte cap counts what the line grows by, quotes and escapes included`() {
        val env = env()
        fun gone(last: Int, letter: String = "b") = changed(*(0 until 50).map { "/$it/${"a".repeat(198)}/${letter.repeat(last)}" }.toTypedArray())

        val event = gone(122)
        assertTrue(event.paths.sumOf { it.length } < ChangedRows.BYTE_CAP, "the bare paths are under the cap")
        assertSame(event, env.attach(event), "their JSON is not")

        val escaped = gone(70, "\"")
        assertTrue(escaped.paths.sumOf { it.length + 3 } < ChangedRows.BYTE_CAP, "quotes and commas alone keep it under the cap")
        assertSame(escaped, env.attach(escaped))

        val under = gone(110)
        val sent = env.attach(under)
        assertEquals(50, sent.gone.size)
        assertTrue(serialiseHydrationEvent(sent).length - serialiseHydrationEvent(under).length <= ChangedRows.BYTE_CAP)
    }

    @Test
    fun `before the first enumeration has completed the event is today's`() {
        val env = env()
        env.stateDb.insertUnhydratedEntry("/a.txt", 5)
        CursorState(env.hydration.stateDb).setDeltaCursor("")

        val event = changed("/a.txt", "/b.txt")
        assertSame(event, env.attach(event))
    }

    @Test
    fun `rows that cannot be read leave the event as it was`() {
        val env = env()
        env.stateDb.insertUnhydratedEntry("/a.txt", 5)
        env.hydration.stateDb.close()

        val event = changed("/a.txt", "/b.txt")
        assertSame(event, env.attach(event))
    }

    @Test
    fun `the members an older client reads are unchanged beside the rows`() {
        val env = env()
        env.stateDb.insertUnhydratedEntry("/b.txt", 5)
        val event = changed("/a.txt", "/b.txt", moved = listOf("/a.txt" to "/b.txt"))

        val line = wire(env.attach(event))

        assertEquals(wire(event), JsonObject(line - setOf("rows", "gone")))
        assertEquals(1, line.getValue("rows").jsonArray.size)
        assertEquals(1, line.getValue("gone").jsonArray.size)
    }
}
