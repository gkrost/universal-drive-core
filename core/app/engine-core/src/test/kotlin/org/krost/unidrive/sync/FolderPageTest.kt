package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** gkrost/universal-drive-core#1717: [directChildrenPage] answers the first rows after a path in String order, or null. */
class FolderPageTest {
    private lateinit var dir: Path
    private lateinit var db: StateDatabase

    @BeforeTest
    fun setUp() {
        dir = TestScratch.directory("unidrive-1717-page")
        db = StateDatabase(dir.resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() {
        db.close()
        dir.toFile().deleteRecursively()
    }

    private fun seed(vararg paths: String) =
        db.batch {
            for (path in paths) {
                db.upsertEntry(
                    SyncEntry(
                        path = path, remoteId = "r$path", remoteHash = null, remoteSize = 0L, remoteModified = null,
                        localMtime = 1L, localSize = 1L, isFolder = false, isPinned = false, isHydrated = false, lastSynced = Instant.now(),
                    ),
                )
            }
        }

    private fun page(folder: String, after: String?, atMost: Int) = db.directChildrenPage(folder, after, atMost)?.map { it.path }

    @Test
    fun `a page holds the folder's own children after the path, in String order and at most as many as asked`() {
        seed("/d/b", "/d/a", "/d/B", "/d/a/deep", "/d/a-1", "/d/a0", "/d/c", "/d0", "/e", "/dd/x", "/top")
        assertEquals(listOf("/d/B", "/d/a", "/d/a-1"), page("/d", null, 3))
        assertEquals(listOf("/d/a0", "/d/b", "/d/c"), page("/d", "/d/a-1", 10))
        assertEquals(listOf("/d0", "/e", "/top"), page("", null, 10))
        assertEquals(emptyList(), page("/d", "/d/c", 10))
        assertEquals(emptyList(), page("/gone", null, 10))
        db.deleteEntry("/d/a0")
        assertEquals(listOf("/d/b"), page("/d", "/d/a-1", 1))
    }

    @Test
    fun `a page is refused where String order and code point order may differ, and only there`() {
        val emoji = "/d/\uD83D\uDCC1"
        val fullWidth = "/d/\uFF21"
        seed("/d/a", "/d/b", emoji, fullWidth)
        assertEquals(listOf(emoji, fullWidth), listOf(fullWidth, emoji).sorted(), "String order; SQLite answers the other way round")
        assertEquals(listOf("/d/a", "/d/b"), page("/d", null, 2))
        assertNull(page("/d", null, 3))
        assertNull(page("/d", "/d/b", 1))
        assertNull(page("/d", fullWidth, 1))
        // The folder's own name is common to every path and orders nothing.
        seed("$emoji/x", "$emoji/y")
        assertEquals(listOf("$emoji/y"), page(emoji, "$emoji/x", 5))
    }

    @Test
    fun `the page read seeks the folder's children and never walks the tree in path order`() {
        seed(*Array(300) { "/d/sub/f$it" }, "/d/a", "/d/z")
        fun plan() =
            db.readForReport("plan") { c ->
                c.prepareStatement("EXPLAIN QUERY PLAN $FOLDER_PAGE_SQL").use { s ->
                    s.executeQuery().use { rs -> buildList { while (rs.next()) add(rs.getString("detail")) } }
                }
            }.joinToString("; ")
        for (statistics in listOf(false, true)) {
            if (statistics) db.withWriter("analyze") { c -> c.createStatement().use { it.execute("ANALYZE") } }
            val detail = plan()
            assertTrue("SEARCH" in detail && "idx_sync_entries_dir_alive" in detail && "SCAN" !in detail, detail)
        }
        assertNotNull(page("/d", null, 5))
    }
}
