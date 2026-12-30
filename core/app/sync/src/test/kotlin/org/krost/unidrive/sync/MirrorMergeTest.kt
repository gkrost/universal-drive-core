package org.krost.unidrive.sync

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/** #1715: how the mirror's merge shares the write lock. What a crash between its chunks leaves: [MirrorMergeCrashTest]. */
@OptIn(ExperimentalCoroutinesApi::class)
class MirrorMergeTest {
    private lateinit var dbFile: Path
    private lateinit var db: StateDatabase
    private lateinit var other: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private lateinit var engine: SyncEngine

    @BeforeTest
    fun setUp() {
        dbFile = TestScratch.directory("mirror-merge-db").resolve("state.db")
        db = StateDatabase(dbFile).also { it.initialize() }
        // Stands in for another process: it does not wait for the lock at all.
        other = StateDatabase(dbFile, busyTimeoutMs = 0).also { it.initialize() }
        provider = FakeCloudProvider()
        engine =
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = TestScratch.directory("mirror-merge"),
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = ProgressReporter.Silent,
            )
        engine.mirrorMerge.chunkRows = 10
        engine.mirrorMerge.holdMs = 0
    }

    @AfterTest
    fun tearDown() {
        other.close()
        db.close()
    }

    private fun item(name: String) =
        CloudItem("id-$name", name, "/$name", 1, false, Instant.EPOCH, null, "hash-$name", null)

    private fun items(count: Int) = (1..count).associate { "/f$it" to item("f$it") }

    private fun row(item: CloudItem) =
        SyncEntry(
            path = item.path,
            remoteId = item.id,
            remoteHash = item.hash,
            remoteSize = item.size,
            remoteModified = item.modified,
            localMtime = null,
            localSize = null,
            isFolder = false,
            isPinned = false,
            isHydrated = true,
            lastSynced = Instant.EPOCH,
        )

    @Test
    fun `a second writer gets in after every chunk of a large merge`() =
        runTest {
            val merged = mutableListOf<Int>()
            engine.mirrorMerge.afterCommit = {
                other.setSyncState("other-writer", "${merged.size}")
                merged += db.getEntryCount()
            }

            engine.mirrorMerge.run(items(35), emptyList())

            assertEquals(listOf(10, 20, 30, 35, 35), merged, "one chunk at a time, and the lock is free after each")
        }

    @Test
    fun `a transaction ends with the chunk that reaches the hold time, and a pause follows it`() =
        runTest {
            var now = 0L
            val merged = mutableListOf<Pair<Long, Int>>()
            engine.mirrorMerge.holdMs = 1_000
            // Read at the start of a transaction and after each of its chunks.
            engine.mirrorMerge.clock = { now.also { now += 500 } }
            engine.mirrorMerge.afterCommit = { merged += currentTime to db.getEntryCount() }

            engine.mirrorMerge.run(items(50), emptyList())

            val pause = ScanWriteBatch.YIELD_MS
            assertEquals(listOf(0L to 20, pause to 40, 2 * pause to 50, 3 * pause to 50), merged)
        }

    @Test
    fun `a parent folder is committed no later than what lies below it`() =
        runTest {
            val folders = listOf("/d/e", "/d").associateWith { item(it.drop(1)).copy(path = it, isFolder = true, hash = null) }
            val delivered = items(12) + ("/d/e/x" to item("d/e/x")) + folders
            engine.mirrorMerge.chunkRows = 1
            engine.mirrorMerge.afterCommit = {
                val paths = db.getAllEntries().map { it.path }.toSet()
                assertEquals(emptyList(), paths.filter { it.lastIndexOf('/') > 0 && it.substringBeforeLast('/') !in paths })
            }

            engine.mirrorMerge.run(delivered, emptyList())

            assertEquals(15, db.getEntryCount())
        }

    @Test
    fun `a change set of one chunk is merged and marked in one transaction`() =
        runTest {
            var commits = 0
            engine.mirrorMerge.afterCommit = { commits++ }

            engine.mirrorMerge.run(items(10), emptyList())

            assertEquals(1, commits)
        }

    @Test
    fun `a waiting row with no entry in the merged changes is marked too`() =
        runTest {
            val apart = item("apart")
            db.upsertEntry(row(apart))

            engine.mirrorMerge.run(items(25), listOf(row(apart).copy(remoteHash = "old") to apart))

            assertEquals(false, assertNotNull(db.getEntry("/apart")).isHydrated)
        }

    @Test
    fun `a chunk that finds the lock taken fails the merge and keeps the chunks before it`() =
        runTest {
            val impatient = StateDatabase(dbFile, busyTimeoutMs = 0).also { it.initialize() }
            try {
                val merge = SyncEngine(provider, impatient, TestScratch.directory("mirror-merge-busy"), conflictPolicy = ConflictPolicy.KEEP_BOTH, reporter = ProgressReporter.Silent).mirrorMerge
                merge.chunkRows = 10
                merge.holdMs = 0
                var commits = 0
                merge.afterCommit = { if (++commits == 2) other.beginBatch() }

                assertFails { merge.run(items(35), emptyList()) }
                other.rollbackBatch()

                assertEquals(20, db.getEntryCount())
                merge.afterCommit = {}
                merge.run(items(35), emptyList())
                assertEquals(35, db.getEntryCount())
                assertNull(db.getAllEntries().firstOrNull { it.isHydrated })
            } finally {
                impatient.close()
            }
        }
}
