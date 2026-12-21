package org.krost.unidrive.engine

import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.model.replayWatermark
import org.krost.unidrive.sync.model.replaysAsEdit
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * The rule the enumeration's reap and `refresh.run`'s reset share: a row whose hydration cache may
 * hold the only copy of an edit that has not reached the cloud is not dropped.
 */
class ReapGuardsTest {
    private lateinit var cacheRoot: Path
    private val inFlight = mutableSetOf<String>()

    @BeforeTest
    fun setUp() {
        cacheRoot = TestScratch.directory("unidrive-reap-guards")
    }

    @AfterTest
    fun tearDown() {
        cacheRoot.toFile().deleteRecursively()
    }

    private fun guards(cachePathOf: (String) -> Path = { cacheRoot.resolve(it.removePrefix("/")) }) =
        RemoteEnumeration.ReapGuards(uploadInFlight = { it in inFlight }, cachePathOf = cachePathOf)

    private val watermark = Instant.parse("2026-03-01T00:00:00Z")

    // The cache copy's mtime the row recorded when it landed; the settle stamp (lastSynced) comes after it.
    private val baseline = watermark.minusSeconds(60)

    private fun row(
        path: String,
        remoteId: String? = "id-$path",
        hydrated: Boolean = true,
    ) = SyncEntry(
        path = path,
        remoteId = remoteId,
        remoteHash = null,
        remoteSize = 1,
        remoteModified = null,
        localMtime = baseline.toEpochMilli(),
        localSize = 5,
        isFolder = false,
        isPinned = false,
        isHydrated = hydrated,
        lastSynced = watermark,
    )

    private fun cacheFile(
        path: String,
        modified: Instant,
    ): Path {
        val file = cacheRoot.resolve(path.removePrefix("/"))
        Files.createDirectories(file.parent)
        Files.writeString(file, "bytes")
        Files.setLastModifiedTime(file, FileTime.from(modified))
        return file
    }

    @Test
    fun sizeChangeDuringEviction() {
        val path = "/race.txt"
        cacheFile(path, baseline)
        val file = cacheRoot.resolve("race.txt")
        val snapshot = cacheEvictionSnapshot(path, guards(), org.slf4j.LoggerFactory.getLogger("test"))!!
        assertFalse(guards().holdsUnsyncedEdit(path, row(path)))
        Files.writeString(file, "longer bytes")
        Files.setLastModifiedTime(file, FileTime.from(baseline))
        evictCacheCopies(listOf(snapshot), guards())
        assertTrue(Files.exists(file), "edited file was deleted")
    }

    @Test
    fun sizeChangeAfterSettlement() {
        val path = "/after.txt"
        cacheFile(path, baseline)
        val file = cacheRoot.resolve("after.txt")
        Files.writeString(file, "longer bytes")
        Files.setLastModifiedTime(file, FileTime.from(baseline))
        assertTrue(guards().holdsUnsyncedEdit(path, row(path)))
    }
    @Test
    fun `a cache copy newer than the row's last-synced watermark is an unsynced edit`() {
        cacheFile("/edited.txt", watermark.plusSeconds(60))
        assertTrue(guards().holdsUnsyncedEdit("/edited.txt", row("/edited.txt")))
    }

    @Test
    fun `the untouched cache copy is not an unsynced edit`() {
        cacheFile("/clean.txt", baseline)
        cacheFile("/older.txt", baseline.minusSeconds(60))
        assertFalse(guards().holdsUnsyncedEdit("/clean.txt", row("/clean.txt")))
        assertFalse(guards().holdsUnsyncedEdit("/older.txt", row("/older.txt")))
    }

    @Test
    fun `a copy the recovery scanner would replay is held even when it is not past the settle stamp`() {
        // `cp -p` over the cache copy: new bytes, an mtime between the baseline and the settle stamp.
        cacheFile("/between.txt", baseline.plusSeconds(30))
        cacheFile("/at-settle.txt", watermark)
        cacheFile("/one-past.txt", baseline.plusMillis(1))
        for (path in listOf("/between.txt", "/at-settle.txt", "/one-past.txt")) {
            val row = row(path)
            val copy = Files.getLastModifiedTime(cacheRoot.resolve(path.removePrefix("/"))).toMillis()
            assertTrue(copy >= row.replayWatermark()!!, "precondition: the scanner replays $path")
            assertTrue(row.replaysAsEdit(copy, 5), "precondition: $path is not the untouched copy")
            assertTrue(guards().holdsUnsyncedEdit(path, row), "$path: what the scanner replays may not be reaped")
        }
    }

    @Test
    fun `the guard holds what the recovery scanner replays, except the untouched copy`() {
        // One function decides both; the guard also keeps its own older rule (a copy past the settle stamp).
        val settled = row("/grid.txt")
        val unsettled = settled.copy(lastSynced = baseline)
        val notHydrated = settled.copy(isHydrated = false)
        for (entry in listOf(settled, unsettled, notHydrated)) {
            for (offset in listOf(-1000L, -1L, 0L, 1L, 2L, 30_000L, 60_000L, 61_000L)) {
                val copy = baseline.plusMillis(offset)
                cacheFile("/grid.txt", copy)
                val replays = copy.toEpochMilli() >= entry.replayWatermark()!!
                val untouched = copy.toEpochMilli() == entry.localMtime
                val pastSettle = copy.isAfter(entry.lastSynced)
                assertEquals(
                    (replays && !untouched) || pastSettle,
                    guards().holdsUnsyncedEdit("/grid.txt", entry),
                    "hydrated=${entry.isHydrated} settled=${entry.lastSynced} copy=$copy",
                )
            }
        }
    }

    @Test
    fun `a row settled in the same millisecond as its copy does not hold the untouched copy`() {
        // Rows written before landings stamped past their copy: the scanner replays the untouched copy (no edit, the
        // same bytes); holding it would refuse every reap and recursive rmdir of a clean file.
        val legacy = row("/legacy.txt").copy(lastSynced = baseline)
        cacheFile("/legacy.txt", baseline)
        assertFalse(guards().holdsUnsyncedEdit("/legacy.txt", legacy))

        val file = cacheRoot.resolve("legacy.txt")
        Files.writeString(file, "longer bytes")
        Files.setLastModifiedTime(file, FileTime.from(baseline))
        assertTrue(guards().holdsUnsyncedEdit("/legacy.txt", legacy), "same mtime, other size: an edit")
    }

    @Test
    fun `a row with no recorded mtime keeps the settle-stamp rule only`() {
        val row = row("/nomtime.txt").copy(localMtime = null)
        cacheFile("/nomtime.txt", watermark.minusSeconds(1))
        assertFalse(guards().holdsUnsyncedEdit("/nomtime.txt", row))
        cacheFile("/nomtime.txt", watermark.plusSeconds(1))
        assertTrue(guards().holdsUnsyncedEdit("/nomtime.txt", row))
    }

    @Test
    fun `a cache copy of an edit the mount noted is an unsynced edit whatever its time says`() {
        // archive#1070: a poll moves last_synced past the edit's time on every delivery of the item; the note does not move.
        cacheFile("/noted.txt", watermark.minusSeconds(60))
        assertTrue(guards().holdsUnsyncedEdit("/noted.txt", row("/noted.txt").copy(editBase = "v1")))
        assertFalse(
            guards().holdsUnsyncedEdit("/gone.txt", row("/gone.txt").copy(editBase = "v1")),
            "a note without a cache copy holds nothing",
        )
    }

    @Test
    fun `a folder row has no bytes to lose and its cache directory moving is not an edit`() {
        // The cache entry of a folder is a directory, and its time moves with whatever is put into it or taken out of it.
        val folder = cacheRoot.resolve("dir")
        Files.createDirectories(folder)
        Files.setLastModifiedTime(folder, FileTime.from(watermark.plusSeconds(60)))

        assertFalse(guards().holdsUnsyncedEdit("/dir", row("/dir").copy(isFolder = true)))
        assertTrue(
            guards().holdsUnsyncedEdit("/dir", row("/dir", remoteId = null).copy(isFolder = true)),
            "a folder that never reached the cloud is still owed to it",
        )
    }

    @Test
    fun `no cache copy and no upload under way is not`() {
        assertFalse(guards().holdsUnsyncedEdit("/absent.txt", row("/absent.txt")))
    }

    @Test
    fun `an upload under way counts, with or without a row`() {
        inFlight += "/uploading.txt"
        assertTrue(guards().holdsUnsyncedEdit("/uploading.txt", row("/uploading.txt")))
        assertTrue(guards().holdsUnsyncedEdit("/uploading.txt", null))
    }

    @Test
    fun `a row that never reached the cloud counts`() {
        assertTrue(guards().holdsUnsyncedEdit("/new.txt", row("/new.txt", remoteId = null)))
        assertFalse(
            guards().holdsUnsyncedEdit("/partial.bin", row("/partial.bin", remoteId = null, hydrated = false)),
            "a sparse partial download has no bytes to upload",
        )
    }

    @Test
    fun `no row and no upload is not, whatever the cache holds`() {
        cacheFile("/orphan.txt", watermark.plusSeconds(60))
        assertFalse(guards().holdsUnsyncedEdit("/orphan.txt", null))
    }

    @Test
    fun `a cache path that cannot be resolved is not an unsynced edit`() {
        val guards = guards(cachePathOf = { throw IllegalArgumentException("no such cache name") })
        assertFalse(guards.holdsUnsyncedEdit("/odd.txt", row("/odd.txt")))
    }
}
