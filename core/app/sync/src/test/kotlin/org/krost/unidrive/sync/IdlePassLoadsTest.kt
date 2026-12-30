package org.krost.unidrive.sync

import kotlinx.coroutines.runBlocking
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** #1715: a mirror pass without changes does not load the state table as full rows, and still sees every row it has to act on. */
class IdlePassLoadsTest {
    private lateinit var syncRoot: Path
    private lateinit var dbFile: Path
    private lateinit var db: StateDatabase
    private lateinit var reconciler: Reconciler
    private val calls = CopyOnWriteArrayList<String>()

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-idle-pass")
        dbFile = TestScratch.directory("unidrive-idle-pass-db").resolve("state.db")
        db = StateDatabase(dbFile).also { it.initialize() }
        reconciler = Reconciler(db, syncRoot, ConflictPolicy.KEEP_BOTH)
    }

    @AfterTest
    fun tearDown() {
        StateDatabaseCallTap.observer = null
        db.close()
    }

    private val t0 = Instant.parse("2026-03-28T12:00:00Z")

    private fun row(
        path: String,
        remoteId: String? = "id-$path",
        hydrated: Boolean = true,
        folder: Boolean = false,
    ): SyncEntry {
        val file = syncRoot.resolve(path.removePrefix("/"))
        val onDisk = !folder && Files.exists(file)
        return SyncEntry(
            path = path,
            remoteId = remoteId,
            remoteHash = "hash".takeIf { remoteId != null && !folder },
            remoteSize = if (folder) 0 else 5,
            remoteModified = t0,
            localMtime = if (onDisk) Files.getLastModifiedTime(file).toMillis() else null,
            localSize = if (onDisk) Files.size(file) else null,
            isFolder = folder,
            isPinned = false,
            isHydrated = hydrated,
            lastSynced = t0,
        )
    }

    private fun file(
        path: String,
        text: String = "hello",
    ): Path = syncRoot.resolve(path.removePrefix("/")).also { Files.createDirectories(it.parent); Files.writeString(it, text) }

    private fun tracked(path: String) {
        file(path)
        db.upsertEntry(row(path))
    }

    private fun recordCalls() {
        StateDatabaseCallTap.observer = { calls.add(it) }
    }

    // The two ways a pass is planned, with no change on either side.
    private fun idlePlans(): Map<String, List<SyncAction>> =
        mapOf(
            "reconcile" to reconciler.reconcile(emptyMap(), emptyMap()),
            "finalizeStreaming" to reconciler.finalizeStreaming(emptyList(), emptyMap(), emptyMap()),
        )

    private fun assertIdlePlans(expected: List<SyncAction>) {
        for ((entryPoint, plan) in idlePlans()) assertEquals(expected.map { it::class to it.path }, plan.map { it::class to it.path }, entryPoint)
    }

    @Test
    fun `an idle plan loads no full table`() {
        db.upsertEntry(row("/dir", folder = true))
        tracked("/dir/a.txt")
        recordCalls()

        assertIdlePlans(emptyList())

        assertTrue("getAllEntries" !in calls, "whole-table read among $calls")
    }

    @Test
    fun `an idle engine pass loads no full table and changes nothing`() {
        db.upsertEntry(row("/dir", folder = true))
        tracked("/dir/a.txt")
        db.setSyncState("delta_cursor", "cursor-1")
        val provider = FakeCloudProvider()
        val engine = SyncEngine(provider, db, syncRoot, conflictPolicy = ConflictPolicy.KEEP_BOTH, reporter = ProgressReporter.Silent)
        val before = db.getAllEntries()
        recordCalls()

        runBlocking { engine.syncOnce() }

        assertTrue("getAllEntries" !in calls, "whole-table read among $calls")
        StateDatabaseCallTap.observer = null
        assertEquals(before, db.getAllEntries())
        assertTrue(provider.deletedPaths.isEmpty() && provider.uploadAttempts.isEmpty())
    }

    @Test
    fun `a pending upload is planned in a pass without changes`() {
        tracked("/a.txt")
        file("/pending.txt")
        db.upsertEntry(row("/pending.txt", remoteId = null))

        assertIdlePlans(listOf(SyncAction.Upload("/pending.txt")))
    }

    @Test
    fun `a row that waits for its content is planned in a pass without changes`() {
        tracked("/a.txt")
        file("/waiting.txt", "")
        db.upsertEntry(row("/waiting.txt", hydrated = false))

        for ((entryPoint, plan) in idlePlans()) {
            assertEquals("id-/waiting.txt", assertNotNull(plan.singleOrNull() as? SyncAction.DownloadContent, entryPoint).remoteItem.id)
        }
    }

    @Test
    fun `a quarantined row is judged from the loaded table and stays unplanned beside a waiting one`() {
        file("/dead.txt", "")
        db.upsertEntry(row("/dead.txt", hydrated = false))
        assertTrue(db.setDownloadQuarantine("id-/dead.txt", t0))
        recordCalls()
        assertIdlePlans(emptyList())
        assertEquals(2, calls.count { it == "getAllEntries" }, "one load per plan: $calls")

        file("/waiting.txt", "")
        db.upsertEntry(row("/waiting.txt", hydrated = false))
        for ((entryPoint, plan) in idlePlans()) assertEquals(listOf("/waiting.txt"), plan.map { it.path }, entryPoint)
    }

    @Test
    fun `a remote delete not applied yet is planned in a pass without changes`() {
        tracked("/gone.txt")
        assertTrue(db.setPendingLocal("/gone.txt", PendingLocal.DELETE))

        for ((entryPoint, plan) in idlePlans()) {
            assertTrue(plan.singleOrNull() is SyncAction.DeleteLocal, "$entryPoint: $plan")
        }
    }

    @Test
    fun `an idle plan forgets the folder deletes the plan before it dropped`() {
        db.upsertEntry(row("/cloud", folder = true, hydrated = false))
        reconciler.reconcile(emptyMap(), mapOf("/cloud" to ChangeState.DELETED))
        assertEquals(listOf("/cloud"), reconciler.lastUnhydratedFolderDeletes)

        for (plan in listOf({ reconciler.reconcile(emptyMap(), emptyMap()) }, { reconciler.finalizeStreaming(emptyList(), emptyMap(), emptyMap()) })) {
            reconciler.reconcile(emptyMap(), mapOf("/cloud" to ChangeState.DELETED))
            plan()
            assertEquals(emptyList(), reconciler.lastUnhydratedFolderDeletes)
        }
    }

    @Test
    fun `the scan loads no full rows and reports every status as before`() {
        everyStatus()
        recordCalls()

        val changes = LocalScanner(syncRoot, db).scan()

        assertTrue("getAllEntries" !in calls, "whole-table read among $calls")
        assertEquals(expectedOfEveryStatus, changes)
    }

    @Test
    fun `rows replaced by another writer during the walk are neither new nor deleted`() {
        everyStatus()
        val other = StateDatabase(dbFile).also { it.initialize() }
        try {
            val scanner =
                LocalScanner(syncRoot, db, walkFileTree = { start, visitor ->
                    for (e in other.getAllEntries().filter { it.remoteId != null }) {
                        other.setStatusTrashed(e.remoteId!!)
                        other.upsertEntry(e.copy(remoteId = "new-${e.remoteId}"))
                    }
                    Files.walkFileTree(start, visitor)
                })

            assertEquals(expectedOfEveryStatus, scanner.scan())
        } finally {
            other.close()
        }
    }

    @Test
    fun `a touched file refreshes its mtime and keeps every other column of its row`() {
        val file = file("/touched.txt")
        val full =
            row("/touched.txt").copy(
                remoteHash = HashVerifier.computeHash(file, HashAlgorithm.Sha256Hex),
                isPinned = true,
                parentUuid = "parent",
                remoteVersion = "v7",
                remoteContentId = "c7",
                localMtime = 1_000L,
            )
        db.upsertEntry(full)

        assertEquals(emptyMap(), LocalScanner(syncRoot, db, hashAlgorithm = HashAlgorithm.Sha256Hex).scan())

        assertEquals(full.copy(localMtime = Files.getLastModifiedTime(file).toMillis()), db.getEntry("/touched.txt"))
    }

    private val expectedOfEveryStatus =
        mapOf(
            "/dir/edited.txt" to ChangeState.MODIFIED,
            "/dir/filled-stub.txt" to ChangeState.MODIFIED,
            "/dir/new.txt" to ChangeState.NEW,
            "/missing" to ChangeState.DELETED,
            "/missing/hydrated.txt" to ChangeState.DELETED,
            "/missing/cloud-only.txt" to ChangeState.DELETED,
            "/missing/pending.txt" to ChangeState.DELETED,
        )

    private fun everyStatus() {
        db.upsertEntry(row("/dir", folder = true))
        tracked("/dir/same.txt")
        file("/dir/edited.txt", "longer than before")
        db.upsertEntry(row("/dir/edited.txt").copy(localSize = 5))
        file("/dir/pending.txt")
        db.upsertEntry(row("/dir/pending.txt", remoteId = null))
        file("/dir/stub.txt", "")
        db.upsertEntry(row("/dir/stub.txt", hydrated = false))
        file("/dir/filled-stub.txt", "the user's own bytes")
        db.upsertEntry(row("/dir/filled-stub.txt", hydrated = false).copy(localMtime = null, localSize = null))
        file("/dir/quarantined.txt", "")
        db.upsertEntry(row("/dir/quarantined.txt", hydrated = false))
        db.setDownloadQuarantine("id-/dir/quarantined.txt", t0)
        file("/dir/new.txt")
        db.upsertEntry(row("/missing", folder = true))
        db.upsertEntry(row("/missing/hydrated.txt"))
        db.upsertEntry(row("/missing/cloud-only.txt", hydrated = false))
        db.upsertEntry(row("/missing/pending.txt", remoteId = null))
        db.upsertEntry(row("/trashed.txt"))
        db.setStatusTrashed("id-/trashed.txt")
    }
}
