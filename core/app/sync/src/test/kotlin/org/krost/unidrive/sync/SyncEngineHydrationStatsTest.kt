package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.SyncAction
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1250: the mirror engine records `hydration_stats` too, beside the mount
 * front-end. The columns' semantics are the store's (`HydrationStatsTableTest`); these tests pin the
 * engine's call sites: a reconcile-download places (kind `sync`), an upload is an access (the count and
 * `last_type` untouched, `last` never moves back), and a download that placed nothing records nothing.
 * Real database file in a scratch folder, like the engine tests this models.
 */
class SyncEngineHydrationStatsTest {
    private lateinit var syncRoot: Path
    private lateinit var dbPath: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private lateinit var engine: SyncEngine

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-stats-engine-root")
        dbPath = TestScratch.directory("unidrive-stats-engine-db").resolve("state.db")
        db = StateDatabase(dbPath)
        db.initialize()
        provider = FakeCloudProvider()
        engine =
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = syncRoot,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = ProgressReporter.Silent,
            )
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    private class StatsRow(
        val count: Long,
        val lastType: String,
        val first: Long,
        val last: Long,
    )

    private fun statsRow(path: String): StatsRow? =
        DriverManager.getConnection("jdbc:sqlite:$dbPath").use { c -> statsRowOf(c, path) }

    private fun statsRowOf(
        c: java.sql.Connection,
        path: String,
    ): StatsRow? =
        c.prepareStatement("SELECT count, last_type, first, last FROM hydration_stats WHERE path = ?").use { stmt ->
            stmt.setString(1, path)
            stmt.executeQuery().use { rs ->
                if (!rs.next()) null else StatsRow(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getLong(4))
            }
        }

    private fun cloudItem(
        path: String,
        size: Long = 100,
    ) = CloudItem(
        id = "id-$path",
        name = path.substringAfterLast("/"),
        path = path,
        size = size,
        isFolder = false,
        modified = Instant.parse("2026-03-28T12:00:00Z"),
        created = Instant.parse("2026-03-28T10:00:00Z"),
        hash = "hash-$path",
        mimeType = "application/octet-stream",
    )

    private fun seedSyncedRow(path: String, size: Int) {
        db.upsertEntry(
            SyncEntry(
                path = path,
                remoteId = "id-$path",
                remoteHash = "hash-$path",
                remoteSize = size.toLong(),
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(),
                localSize = size.toLong(),
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            ),
        )
    }

    @Test
    fun `a reconcile-download records a placement of kind sync`() =
        runTest {
            provider.files["/doc.txt"] = "remote bytes".toByteArray()
            provider.deltaItems = listOf(cloudItem("/doc.txt", size = 12))

            engine.syncOnce()

            assertTrue(Files.exists(syncRoot.resolve("doc.txt")), "the pass downloaded the file")
            val row = assertNotNull(statsRow("/doc.txt"), "the download placed content: the row exists")
            assertEquals(1L, row.count, "one placement")
            assertEquals("sync", row.lastType, "the mirror engine's reconcile download names its kind")
            assertTrue(row.first > 0, "the placement stamps first")
        }

    @Test
    fun `an upload records an access without raising the placement count`() =
        runTest {
            provider.files["/doc.txt"] = "remote bytes".toByteArray()
            provider.deltaItems = listOf(cloudItem("/doc.txt", size = 12))
            engine.syncOnce()
            val afterDownload = assertNotNull(statsRow("/doc.txt"))

            // A local edit: the next pass uploads it. The write the upload carried is the access.
            Files.writeString(syncRoot.resolve("doc.txt"), "a local edit")
            Files.setLastModifiedTime(
                syncRoot.resolve("doc.txt"),
                FileTime.from(Instant.parse("2026-03-28T13:00:00Z")),
            )
            // Set back, so that an access in the same minute as the download still shows.
            DriverManager.getConnection("jdbc:sqlite:$dbPath").use { c ->
                c.createStatement().use { it.executeUpdate("UPDATE hydration_stats SET last = 1") }
            }
            engine.syncOnce()
            assertTrue("/doc.txt" in provider.uploadedPaths, "the pass uploaded the edit")

            val afterUpload = assertNotNull(statsRow("/doc.txt"))
            assertEquals(1L, afterUpload.count, "an access does not raise the placement count")
            assertEquals("sync", afterUpload.lastType, "an access does not move last_type")
            assertTrue(afterUpload.last >= afterDownload.last - ACCESS_TIME_PRECISION_MS, "the upload reported the access: ${afterUpload.last}")
        }

    @Test
    fun `a download that placed no content records no placement`() =
        runTest {
            provider.files["/ok.txt"] = "fine".toByteArray()
            provider.files["/bad.txt"] = "broken".toByteArray()
            provider.permanentDownloadFailurePaths += "/bad.txt"
            provider.deltaItems =
                listOf(
                    cloudItem("/ok.txt", size = 4),
                    cloudItem("/bad.txt", size = 6),
                )

            runCatching { engine.syncOnce() } // the failed download may end the pass; either way it placed nothing

            assertNull(statsRow("/bad.txt"), "no placement for the download that placed nothing")
            assertNotNull(statsRow("/ok.txt"), "the sibling's download still recorded its placement")
        }

    @Test
    fun `a metadata-only touch records nothing`() =
        runTest {
            seedSyncedRow("/notes.md", 16)
            val touched = cloudItem("/notes.md", size = 16).copy(modified = Instant.parse("2026-03-28T12:05:00Z"))
            Files.writeString(syncRoot.resolve("notes.md"), "the synced bytes")
            Files.setLastModifiedTime(
                syncRoot.resolve("notes.md"),
                FileTime.from(Instant.parse("2026-03-28T12:00:00Z")),
            )

            engine.applyTouchMetadata(SyncAction.TouchMetadata("/notes.md", touched))

            assertNull(statsRow("/notes.md"), "no transfer, no row")
        }

    @Test
    fun `a failed upload records no access`() =
        runTest {
            seedSyncedRow("/doc.txt", 12)
            Files.writeString(syncRoot.resolve("doc.txt"), "a local edit")
            Files.setLastModifiedTime(
                syncRoot.resolve("doc.txt"),
                FileTime.from(Instant.parse("2026-03-28T13:00:00Z")),
            )
            provider.uploadThrowByPath["/doc.txt"] = ProviderException("the provider refused")

            runCatching { engine.syncOnce() } // the failed upload may end the pass; either way it wrote no access

            assertTrue("/doc.txt" in provider.uploadAttempts, "the pass attempted the upload")
            assertTrue("/doc.txt" !in provider.uploadedPaths, "the upload did not complete")
            assertNull(statsRow("/doc.txt"), "no placement was ever made and the failed upload recorded no access")
        }
}
