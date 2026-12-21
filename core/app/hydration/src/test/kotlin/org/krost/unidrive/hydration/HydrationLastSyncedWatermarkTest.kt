package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1549, the engine side: a copy the engine itself writes into a mount profile's cache
 * (`get`, a cold `open_read`, a `pin` download — all one hydration landing, `MountEngine.ensureHydratedLocked`) must
 * be SKIPPED by the co-daemon's cache_scanner (`mount/src/cache_scanner.rs` `scan_and_replay`), which replays every
 * cache copy whose mtime is >= the watermark `hydration.last_synced` answers (`>=` on purpose: a created-then-crashed
 * file must replay on a tie). The verb answers one millisecond past the copy's mtime once the row is settled with a
 * later stamp, so the copy as written is skipped and every other cache mtime replays — a later edit, and one that
 * only carries a newer mtime than the copy's (`cp -p`, `rsync -t`, `touch -r`), even one older than the settle stamp.
 * A row without a cache copy answers as before; a created row still answers the tie `create` wrote.
 */
class HydrationLastSyncedWatermarkTest {

    /** The comparison `cache_scanner.rs` makes: it replays unless cache_mtime < watermark. */
    private fun replayed(
        cacheMtimeMs: Long,
        watermark: LastSyncedResult,
    ): Boolean {
        assertTrue(watermark is LastSyncedResult.Ok, "the scanner needs a watermark, got $watermark")
        return cacheMtimeMs >= watermark.mtimeEpochMillis
    }

    private fun seedCold(env: HydrationTestEnv, path: String, content: String) {
        env.stateDb.insertUnhydratedEntry(path, remoteSize = content.length.toLong())
        env.syncEngine.seedRemoteContent(path, content)
    }

    private fun copyMtimeMs(env: HydrationTestEnv, path: String): Long =
        Files.getLastModifiedTime(env.syncEngine.resolveCachePath(path)).toMillis()

    @Test
    fun `a get copy answers a watermark past the copy mtime`() = runTest {
        val env = HydrationTestEnv()
        seedCold(env, "/get.txt", "hello")

        assertEquals(HydrateResult.Ok, env.hydration.hydrate("/get.txt"))

        assertFalse(
            replayed(copyMtimeMs(env, "/get.txt"), env.hydration.lastSynced("/get.txt")),
            "the copy get wrote must sit below the answered watermark, or the scanner replays it at every start",
        )
    }

    @Test
    fun `a cold open_read copy answers a watermark past the copy mtime`() = runTest {
        val env = HydrationTestEnv()
        seedCold(env, "/read.txt", "bytes")

        assertTrue(env.hydration.openForRead("conn1", "h1", "/read.txt") is OpenResult.Ok)

        assertFalse(
            replayed(copyMtimeMs(env, "/read.txt"), env.hydration.lastSynced("/read.txt")),
            "the copy a cold read wrote must sit below the answered watermark",
        )
    }

    @Test
    fun `a pin download copy answers a watermark past the copy mtime`() = runTest {
        val env = HydrationTestEnv()
        env.syncEngine.seedRemoteContent("/pin.txt", "pinned")
        // The row shape a pin rule leaves (gkrost/universal-drive-core#1450 B2); its download is hydration.hydrate
        // (the daemon wires MountPins with { p -> h.hydrate(p) }), so the landing is the same one get takes.
        env.stateDb.upsert(
            SyncEntry(
                path = "/pin.txt",
                remoteId = "id-/pin.txt",
                remoteHash = "hash-/pin.txt",
                remoteSize = "pinned".length.toLong(),
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = true,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )

        assertEquals(HydrateResult.Ok, env.hydration.hydrate("/pin.txt"))

        assertFalse(
            replayed(copyMtimeMs(env, "/pin.txt"), env.hydration.lastSynced("/pin.txt")),
            "the copy a pin download wrote must sit below the answered watermark",
        )
    }

    @Test
    fun `a rewrite whose mtime sits between the copy and the settle stamp replays`() = runTest {
        val env = HydrationTestEnv()
        // The mtime-preserving rewrite (cp -p, rsync -t, touch -r, an archive extraction) of a copy whose cloud
        // time is years older: the row was settled 5 s after it took the copy's mtime, and the rewrite carries an
        // mtime one millisecond past the copy's, far below the settle stamp. The scanner comparison must replay it.
        val baseline = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli()
        env.stateDb.upsert(
            SyncEntry(
                path = "/cp.txt",
                remoteId = "id-/cp.txt",
                remoteHash = "hash-/cp.txt",
                remoteSize = 5L,
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = baseline,
                localSize = 5L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.ofEpochMilli(baseline + 5_000),
            ),
        )
        val copy = env.syncEngine.resolveCachePath("/cp.txt")
        Files.createDirectories(copy.parent)
        Files.writeString(copy, "hello")
        Files.setLastModifiedTime(copy, java.nio.file.attribute.FileTime.fromMillis(baseline + 1))

        assertTrue(
            replayed(baseline + 1, env.hydration.lastSynced("/cp.txt")),
            "a rewrite newer than the copy's mtime replays even though the settle stamp is later still",
        )
    }

    @Test
    fun `a settled row answers one millisecond past the copy not the settle stamp`() = runTest {
        val env = HydrationTestEnv()
        val baseline = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli()
        env.stateDb.upsert(
            SyncEntry(
                path = "/settled.txt",
                remoteId = "id-/settled.txt",
                remoteHash = "hash-/settled.txt",
                remoteSize = 5L,
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = baseline,
                localSize = 5L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.ofEpochMilli(baseline + 5_000),
            ),
        )

        val r = env.hydration.lastSynced("/settled.txt")

        assertTrue(r is LastSyncedResult.Ok)
        assertEquals(baseline + 1, r.mtimeEpochMillis)
    }

    @Test
    fun `an edit after the hydration replays under the scanner comparison`() = runTest {
        val env = HydrationTestEnv()
        seedCold(env, "/edit.txt", "clean")
        assertEquals(HydrateResult.Ok, env.hydration.hydrate("/edit.txt"))

        // Bounded: the edit must carry an mtime past the landing's millisecond, as any real edit does.
        Thread.sleep(2)
        Files.writeString(env.syncEngine.resolveCachePath("/edit.txt"), "edited")

        assertTrue(
            replayed(copyMtimeMs(env, "/edit.txt"), env.hydration.lastSynced("/edit.txt")),
            "an edit written after the hydration sits above the watermark, so the scanner still replays it",
        )
    }

    @Test
    fun `a created row answers the stamps create wrote so the crash tie replays`() = runTest {
        val env = HydrationTestEnv()

        assertTrue(env.hydration.create("conn1", "c1", "/new.txt") is CreateResult.Ok)

        // create stamps localMtime = now and lastSynced = the same now (HydrationImpl.createAdmitted), so the empty
        // copy it prepared ties the watermark: the tie is the scanner's motivating case (a created-then-crashed file).
        // The verb must keep answering exactly that stamp, never a later one.
        val stamp = assertNotNull(env.stateDb.localMtimeOf("/new.txt"))
        assertEquals(stamp, (env.hydration.lastSynced("/new.txt") as LastSyncedResult.Ok).mtimeEpochMillis)
    }

    @Test
    fun `a hydrated row whose settle stamp is not past its baseline answers the baseline`() = runTest {
        val env = HydrationTestEnv()
        // insertHydratedEntry spells a settle stamp later than the fixed baseline; this row spells the tie a
        // landing that shares the millisecond with its copy leaves (the `lastSynced returns Ok` pin, moved here).
        env.stateDb.upsert(
            SyncEntry(
                path = "/foo.txt",
                remoteId = "id-/foo.txt",
                remoteHash = "hash-/foo.txt",
                remoteSize = 5L,
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(),
                localSize = 5L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.parse("2026-03-28T12:00:00Z"),
            ),
        )

        val r = env.hydration.lastSynced("/foo.txt")

        assertTrue(r is LastSyncedResult.Ok)
        assertEquals(Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(), r.mtimeEpochMillis)
    }

    @Test
    fun `an unhydrated row answers its stored mtime not the settle stamp`() = runTest {
        val env = HydrationTestEnv()
        val baseline = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli()
        // The dehydrate shape: markUnhydrated keeps localMtime, a later writer may stamp lastSynced. No cache copy
        // answers for it, so the verb keeps answering the stored mtime, as before.
        env.stateDb.upsert(
            SyncEntry(
                path = "/freed.txt",
                remoteId = "id-/freed.txt",
                remoteHash = "hash-/freed.txt",
                remoteSize = 5L,
                remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                localMtime = baseline,
                localSize = 5L,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )

        assertEquals(baseline, (env.hydration.lastSynced("/freed.txt") as LastSyncedResult.Ok).mtimeEpochMillis)
    }
}
