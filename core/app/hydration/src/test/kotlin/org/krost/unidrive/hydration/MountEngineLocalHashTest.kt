package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.*
import org.krost.unidrive.engine.FileEventTally
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.security.MessageDigest
import java.time.Instant
import kotlin.test.*
import org.krost.unidrive.testing.TestScratch

/**
 * archive#396: the local hash the mount operations record (moved here from `SyncEngineLocalHashTest`
 * with the operations, archive#560 U3). A write-back through the cache and a mount-mode re-download must
 * record the hash of the bytes they just sent or placed, so LocalScanner's touch check never pairs
 * stale bytes with fresh stats. Driven end to end on the mount front-end of its host with
 * a fake hashless provider.
 */
class MountEngineLocalHashTest {
    private lateinit var syncRoot: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("ud-396-root")
        val dbPath = TestScratch.directory("ud-396-db").resolve("state.db")
        db = StateDatabase(dbPath)
        db.initialize()
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    // The scanner captures provider.hashAlgorithm() at construction, so build the engine
    // only after a test has finished configuring the provider.
    private fun engine(cacheRoot: Path? = null) =
        testHost(
            provider = provider,
            db = db,
            syncRoot = syncRoot,
            cacheRoot = cacheRoot,
        )

    private fun remoteFile(
        path: String,
        size: Long,
        id: String = "id-$path",
        hash: String? = null,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast("/"),
        path = path,
        size = size,
        isFolder = false,
        modified = Instant.parse("2026-03-28T12:00:00Z"),
        created = Instant.parse("2026-03-28T10:00:00Z"),
        hash = hash,
        mimeType = null,
    )

    private fun sha256(path: Path): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(Files.readAllBytes(path))
            .joinToString("") { "%02x".format(it) }

    // archive#337: an upload row takes the file's stats after the transfer, so an edit that lands
    // mid-upload is already in the baseline. Its hash must not be recorded too.
    private fun editDuringUpload(edited: ByteArray) {
        provider.duringUpload = { path ->
            Files.write(path, edited)
            Files.setLastModifiedTime(path, FileTime.fromMillis(Files.getLastModifiedTime(path).toMillis() + 60_000L))
            provider.duringUpload = null
        }
    }

    @Test
    fun `a write-back through the cache records the hash of the bytes it just uploaded`() =
        runTest {
            // uploadFromCache is the FUSE write-back path: the bytes live in the daemon's
            // cache copy, and the row records exactly that copy's stats, so its hash must be
            // those bytes' hash. Leaving it null (or keeping a stale one) would strip the
            // touch shield from every mount-edited file.
            val eng = engine()
            provider.deltaItems = emptyList()
            eng.enumerateRemoteIntoState(reset = false)
            // archive#319: the write-back requires the row the FUSE create flow wrote
            // (HydrationImpl.create) — a row-less upload is refused so it cannot
            // resurrect a vanished path. Seed the never-uploaded row here.
            seedLocalOnlyRow("/local.txt")
            val cacheCopy = TestScratch.directory("ud-396-wb").resolve("local.txt")
            val bytes = "written through the mount".toByteArray()
            Files.write(cacheCopy, bytes)

            eng.uploadFromCache("/local.txt", cacheCopy)

            val row = db.getEntry("/local.txt")
            assertNotNull(row?.remoteId, "the write-back was uploaded")
            assertEquals(sha256(cacheCopy), row.localHash)
        }

    // The row HydrationImpl.create writes for a file created through the mount:
    // never uploaded, cache holds the only copy.
    private fun seedLocalOnlyRow(path: String) {
        db.upsertEntry(
            SyncEntry(
                path = path,
                remoteId = null,
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = null,
                localMtime = Instant.now().toEpochMilli(),
                localSize = 0L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            ),
        )
    }

    @Test
    fun `a mount-mode re-download records the hash of the downloaded bytes instead of keeping the stale one`() =
        runTest {
            // ensureHydrated rewrites the row's local stats from the freshly downloaded cache
            // copy; keeping a hash recorded for the previous contents would pair stale bytes
            // with a fresh mtime/size — the stale-hash shape the touch check must never see.
            val cacheRoot = TestScratch.directory("ud-396-hyd-cache")
            val eng = engine(cacheRoot)
            val first = ByteArray(1024) { ((it * 3) and 0xff).toByte() }
            provider.files["/doc.bin"] = first
            provider.deltaItems = listOf(remoteFile("/doc.bin", first.size.toLong()))
            eng.enumerateRemoteIntoState(reset = false)
            eng.ensureHydrated("/doc.bin")
            val staleHash = assertNotNull(db.getEntry("/doc.bin")).localHash
            assertNotNull(staleHash)

            val second = "fresh remote bytes for the re-download".toByteArray()
            provider.files["/doc.bin"] = second
            provider.deltaItems = listOf(remoteFile("/doc.bin", second.size.toLong())) // the drive confirms the shorter file
            val cachePath = eng.resolveCachePath("/doc.bin")
            Files.deleteIfExists(cachePath)
            eng.ensureHydrated("/doc.bin")

            val row = assertNotNull(db.getEntry("/doc.bin"))
            assertEquals(sha256(cachePath), row.localHash)
            assertNotEquals(staleHash, row.localHash)
        }

    @Test
    fun `a write-back whose cache copy changes during the upload records no hash`() =
        runTest {
            val eng = engine()
            provider.deltaItems = emptyList()
            eng.enumerateRemoteIntoState(reset = false)
            // archive#319: the write-back requires the row the FUSE create flow wrote.
            seedLocalOnlyRow("/local.txt")
            val cacheCopy = TestScratch.directory("ud-396-wb-race").resolve("local.txt")
            Files.writeString(cacheCopy, "first version")
            editDuringUpload("edited version".toByteArray())

            eng.uploadFromCache("/local.txt", cacheCopy)

            val row = assertNotNull(db.getEntry("/local.txt"))
            assertNotNull(row.remoteId, "the write-back was uploaded")
            assertNull(row.localHash)
        }

    // gkrost/unidrive-cli#1406 item 1, engine half: the provider's item names the SHA-256 of the bytes it read to send (S3's
    // digest pass, X-tra's seal), and the mount wiring (MountEngine's withSentHash call, `result.sentSha256`) records it for
    // the row, so a write-back of a large file is not hashed a second time. The marker is no hash of the bytes, so a read by
    // the engine would show as the real SHA-256 in the row. Its red check is the mutation at the wiring itself: passing null
    // for `result.sentSha256` there fails this test and nothing else (the provider half's pin lives in :providers:s3, whose
    // module edge keeps a red-checkable S3 mutation out of this suite).
    @Test
    fun `a write-back whose provider reports the sent hash records it without another read of the cache copy`() =
        runTest {
            provider.reportSentSha256 = { bytes -> "marker-${bytes.size}" }
            val eng = engine()
            provider.deltaItems = emptyList()
            eng.enumerateRemoteIntoState(reset = false)
            seedLocalOnlyRow("/local.txt")
            val cacheCopy = TestScratch.directory("ud-1406-wb").resolve("local.txt")
            Files.writeString(cacheCopy, "written through the mount, hashed only as it was sent")

            eng.uploadFromCache("/local.txt", cacheCopy)

            val row = assertNotNull(db.getEntry("/local.txt"))
            assertEquals("marker-${Files.size(cacheCopy)}", row.localHash, "the row took the provider's digest, not a second read's")
            assertEquals(1, provider.uploadSourceReads.get(), "one read of the cache copy: the provider's, as it sent")
        }

    // gkrost/unidrive-cli#438: withDownloadedHash takes the hash read from the staged file before the swap lock only while the
    // placed copy has the stats the staged file had; the cases below pin that guard and the streamed-wins rule directly.
    private fun placedCopy(content: ByteArray): Triple<Path, SyncEntry, Pair<Long, Long>> {
        val placed = TestScratch.directory("ud-438-placed").resolve("doc.bin")
        Files.write(placed, content)
        val stats = Files.getLastModifiedTime(placed).toMillis() to Files.size(placed)
        val row =
            SyncEntry(
                path = "/doc.bin",
                remoteId = "id-doc",
                remoteHash = null,
                remoteSize = content.size.toLong(),
                remoteModified = null,
                localMtime = stats.first,
                localSize = stats.second,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            )
        return Triple(placed, row, stats)
    }

    @Test
    fun `a staged hash whose stats match the placed copy is the hash the row records`() {
        val mount = MountEngine.over(engine())
        val (placed, row, stats) = placedCopy("placed bytes".toByteArray())
        val stagedSha = "ab".repeat(32) // not the bytes' real hash, so recording it proves the prehash was used
        val prehashed = MountEngine.StagedHash(stagedSha, stats.first, stats.second, 7L)

        val recorded = mount.withDownloadedHash(row, placed, stats, DownloadReceipt(bytesWritten = stats.second), FileEventTally(), prehashed)

        assertEquals(stagedSha, recorded.localHash)
    }

    @Test
    fun `a staged hash whose stats differ from the placed copy is dropped and the placed bytes are hashed`() {
        val mount = MountEngine.over(engine())
        val (placed, row, stats) = placedCopy("placed bytes".toByteArray())
        val stagedSha = "cd".repeat(32)
        val prehashed = MountEngine.StagedHash(stagedSha, stats.first + 1_000L, stats.second, 7L)

        val recorded = mount.withDownloadedHash(row, placed, stats, DownloadReceipt(bytesWritten = stats.second), FileEventTally(), prehashed)

        assertNotEquals(stagedSha, recorded.localHash, "a hash of other bytes must not be recorded for the placed copy")
        assertEquals(sha256(placed), recorded.localHash)
    }

    @Test
    fun `a hash streamed by the provider wins over a staged hash`() {
        val mount = MountEngine.over(engine())
        val (placed, row, stats) = placedCopy("placed bytes".toByteArray())
        val streamedSha = "ef".repeat(32)
        val receipt =
            DownloadReceipt(bytesWritten = stats.second, plaintextSha256 = streamedSha, stagedSize = stats.second, stagedMtimeMillis = stats.first)
        val prehashed = MountEngine.StagedHash("12".repeat(32), stats.first, stats.second, 7L)

        val recorded = mount.withDownloadedHash(row, placed, stats, receipt, FileEventTally(), prehashed)

        assertEquals(streamedSha, recorded.localHash)
    }
}
