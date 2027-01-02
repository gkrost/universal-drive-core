package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class StateDatabaseRefusedCreateTest {
    private val db = StateDatabase(TestScratch.directory("refused-creates").resolve("state.db")).also { it.initialize() }

    @AfterTest
    fun close() = db.close()

    private fun entry(
        path: String,
        remoteId: String? = null,
    ) = SyncEntry(
        path = path,
        remoteId = remoteId,
        remoteHash = null,
        remoteSize = 0,
        remoteModified = null,
        localMtime = 1,
        localSize = 4,
        isFolder = false,
        isPinned = false,
        isHydrated = true,
        lastSynced = Instant.parse("2026-03-28T12:00:00Z"),
    )

    private fun refused(path: String) {
        db.upsertEntry(entry(path))
        db.markCreateRefused(assertNotNull(db.pendingRowId(path)), path, "1|4")
        assertTrue(db.createRefused(path))
    }

    private fun records(): Int =
        db.readTable("test") { it.query("SELECT COUNT(*) FROM refused_creates", {}) { getInt(1) } }

    @Test
    fun `a rewrite, a rename and a reset keep the record with the row`() {
        refused("/d/a.txt")
        db.upsertEntry(entry("/d/a.txt").copy(localMtime = 2))
        assertTrue(db.createRefused("/d/a.txt"))

        db.renamePrefix("/d", "/e")
        assertTrue(db.createRefused("/e/a.txt"))
        assertFalse(db.createRefused("/d/a.txt"))

        db.resetKeepingPending()
        assertTrue(db.createRefused("/e/a.txt"))
    }

    @Test
    fun `a new row at the path and a row the cloud holds do not carry it`() {
        refused("/a.txt")
        db.deleteEntry("/a.txt")
        db.upsertEntry(entry("/a.txt"))
        assertFalse(db.createRefused("/a.txt"), "another file under the same name")

        refused("/b.txt")
        db.upsertEntry(entry("/b.txt", remoteId = "id-b"))
        assertNull(db.pendingRowId("/b.txt"))
        assertFalse(db.createRefused("/b.txt"))
    }

    @Test
    fun `the refused bytes count only under the name they were refused for and until the client asks again`() {
        refused("/a.txt")
        assertEquals("1|4", db.createRefusedStamp("/a.txt"))

        db.renamePrefix("/a.txt", "/b.txt")
        assertNull(db.createRefusedStamp("/b.txt"))
        assertTrue(db.createRefused("/b.txt"))

        refused("/b.txt")
        assertEquals("1|4", db.createRefusedStamp("/b.txt"), "refused under the new name too")
        db.forgetCreateRefusedStamp("/b.txt")
        assertNull(db.createRefusedStamp("/b.txt"))
        assertTrue(db.createRefused("/b.txt"))
    }

    @Test
    fun `the records of rows that are gone are dropped with the next one`() {
        refused("/a.txt")
        db.deleteEntry("/a.txt")

        refused("/b.txt")

        assertEquals(1, records())
    }

    @Test
    fun `the records of uploaded or trashed rows are dropped and a trashed row is not marked`() {
        refused("/uploaded.txt")
        db.upsertEntry(entry("/uploaded.txt", remoteId = "id-uploaded"))
        db.markCreateRefused("id-uploaded", "/uploaded.txt", null)
        assertEquals(0, records())

        db.upsertEntry(entry("/trashed.txt"))
        val trashedId = assertNotNull(db.pendingRowId("/trashed.txt"))
        db.withWriter("test-trash") { c ->
            c.prepareStatement("UPDATE sync_entries SET status='TRASHED' WHERE remote_id=?").use {
                it.setString(1, trashedId)
                assertEquals(1, it.executeUpdate())
            }
        }
        db.markCreateRefused(trashedId, "/trashed.txt", null)
        assertEquals(0, records())

        refused("/live.txt")
        assertEquals(1, records())
    }
}
