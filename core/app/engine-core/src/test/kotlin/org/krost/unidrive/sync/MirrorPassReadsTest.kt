package org.krost.unidrive.sync

import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** #1715: the narrow reads of a mirror pass agree with the full rows ([StateDatabase.getAllEntries]). */
class MirrorPassReadsTest {
    private lateinit var db: StateDatabase

    @BeforeTest
    fun setUp() {
        db = StateDatabase(TestScratch.directory("unidrive-pass-reads").resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() = db.close()

    private val t0 = Instant.parse("2026-03-28T12:00:00.123456789Z")

    private fun row(path: String) =
        SyncEntry(
            path = path,
            remoteId = "id-$path",
            remoteHash = "hash-$path",
            remoteSize = 3_000_000_000,
            remoteModified = t0,
            localMtime = 1_711_627_200_000,
            localSize = 3_000_000_001,
            isFolder = false,
            isPinned = true,
            isHydrated = true,
            lastSynced = t0,
            localHash = "local-$path",
        )

    private fun judged(e: SyncEntry) =
        listOf(e.path, e.remoteId, e.remoteHash, e.remoteSize, e.remoteModified, e.localMtime, e.localSize, e.isFolder, e.isHydrated, e.localHash)

    @Test
    fun `a row for the scan carries every column the scan judges by, for every kind of row`() {
        db.upsertEntry(row("/plain"))
        db.upsertEntry(row("/nulls").copy(remoteHash = null, remoteModified = null, localMtime = null, localSize = null, localHash = null))
        db.upsertEntry(row("/zero").copy(localMtime = 0, localSize = 0, remoteSize = 0))
        db.upsertEntry(row("/dir").copy(isFolder = true))
        db.upsertEntry(row("/cloud-only").copy(isHydrated = false))
        db.upsertEntry(row("/pending").copy(remoteId = null))
        db.upsertEntry(row("/partial").copy(remoteId = null, isHydrated = false))
        db.upsertEntry(row("/trashed"))
        db.setStatusTrashed("id-/trashed")

        val narrow = db.rowsForScan()

        assertEquals(db.getAllEntries().map(::judged), narrow.values.map(::judged))
        assertEquals(narrow.values.map { it.path }, narrow.keys.toList())
    }

    @Test
    fun `the rows for the scan are one state of the table, not a sweep in steps`() {
        db.batch { for (i in 0..StateDatabase.ALIVE_SCAN_CHUNK_ROWS) db.upsertEntry(row("/f$i")) }
        val before = db.getAllEntries().mapTo(HashSet()) { it.path }
        db.aliveScanChunkGap = {
            val last = db.getEntry("/f${StateDatabase.ALIVE_SCAN_CHUNK_ROWS}")!!
            db.setStatusTrashed(last.remoteId!!)
        }

        assertEquals<Set<String>>(before, db.rowsForScan().keys)
    }

    @Test
    fun `a table in sync awaits no recovery`() {
        assertFalse(db.mayAwaitRecovery(), "an empty table")
        db.upsertEntry(row("/plain"))
        db.upsertEntry(row("/dir").copy(isFolder = true, isHydrated = false))
        db.upsertEntry(row("/trashed").copy(isHydrated = false))
        db.setStatusTrashed("id-/trashed")

        assertFalse(db.mayAwaitRecovery())
    }

    @Test
    fun `every kind of row the reconciler recovers awaits recovery`() {
        fun awaits(
            kind: String,
            write: () -> Unit,
        ) {
            write()
            assertTrue(db.mayAwaitRecovery(), kind)
            db.deleteEntry("/x")
            assertFalse(db.mayAwaitRecovery(), "only the $kind row was waiting")
        }
        db.upsertEntry(row("/plain"))
        awaits("pending upload") { db.upsertEntry(row("/x").copy(remoteId = null)) }
        awaits("waiting for content") { db.upsertEntry(row("/x").copy(isHydrated = false)) }
        awaits("partial download") { db.upsertEntry(row("/x").copy(remoteId = null, isHydrated = false)) }
        awaits("quarantined") {
            db.upsertEntry(row("/x").copy(isHydrated = false))
            db.setDownloadQuarantine("id-/x", t0)
        }
        awaits("unapplied delete") {
            db.upsertEntry(row("/x"))
            db.setPendingLocal("/x", PendingLocal.DELETE)
        }
        awaits("unapplied folder") {
            db.upsertEntry(row("/x").copy(isFolder = true))
            db.setPendingLocal("/x", PendingLocal.MKDIR)
        }
    }
}
