package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.setPinned
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes

/**
 * gkrost/universal-drive-core#1711: a profile without a content cache (budget -1, the default) evicts the copies that were
 * let go of when their grace ends, and walks the cache folder only at the start and every
 * [HydrationImpl.EVICTION_RECONCILE_INTERVAL_MS]. The grace, the pass delay and the walk interval are the product's own;
 * they run on virtual time through [HydrationImpl.clock].
 */
@OptIn(ExperimentalCoroutinesApi::class)
class HydrationReleasedCopiesTest {
    private companion object {
        const val GRACE = HydrationImpl.CACHE_ACCESS_GRACE_MS
        const val PASS_DELAY = HydrationImpl.EVICTION_DELAY_MS
        const val START_MS = 1_800_000_000_000L
        val REAL_FILE_WORK_BUDGET = 5.minutes
    }

    private class Env(
        val provider: MemProvider,
        val db: StateDatabase,
        val engine: MountHost,
    ) {
        fun copyOf(path: String): Path = engine.resolveCachePath(path)

        fun hasCopy(path: String): Boolean = Files.exists(copyOf(path))
    }

    // The files of [read] are in the cloud, in the state and, read once by an earlier run, in the cache.
    private fun env(vararg read: String): Env {
        val provider = MemProvider()
        val db = StateDatabase(TestScratch.directory("ud-1711-db").resolve("state.db"))
        db.initialize()
        val engine =
            testHost(
                provider = provider,
                db = db,
                syncRoot = TestScratch.directory("ud-1711-root"),
                cacheRoot = TestScratch.directory("ud-1711-cache"),
                cacheKey = "ud-1711-isolated-profile",
            )
        return Env(provider, db, engine).also { if (read.isNotEmpty()) seedRead(it, *read) }
    }

    // Seeded after a start sweep where a test wants the copies to be there: the sweep takes them.
    private fun seedRead(
        env: Env,
        vararg paths: String,
    ) {
        for (path in paths) {
            val folder = path.substringBeforeLast('/')
            if (folder.isNotEmpty() && folder !in env.provider.items) env.provider.seedFolder(folder)
            env.provider.seed(path, "cloud bytes of $path".toByteArray())
        }
        runBlocking {
            MountEngine.over(env.engine).enumerateRemoteIntoState(true)
            for (path in paths) env.engine.ensureHydrated(path)
        }
    }

    private fun TestScope.hydration(
        env: Env,
        budget: Long = HydrationImpl.CACHE_DISABLED_BYTES,
    ) = HydrationImpl(env.engine, env.db, recoveryUploadScope = this, cacheMaxBytes = budget)
        .also { it.clock = { START_MS + currentTime } }

    private suspend fun HydrationImpl.readOnce(path: String) {
        assertIs<OpenResult.Ok>(openForRead("conn", "read $path", path))
        closeHandle("conn", "read $path")
    }

    // An edit of [path] through the mount: the truncating open, the bytes, the hand-over to the upload queue.
    private suspend fun HydrationImpl.write(
        path: String,
        text: String,
    ) {
        val opened = assertIs<OpenResult.Ok>(openWriteBegin("conn", path, "write $path"))
        Files.writeString(opened.cachePath, text)
        assertIs<OpenResult.Ok>(openForWrite("conn", "write $path", path, opened.cachePath, baseEtag = null))
        closeHandle("conn", "write $path")
    }

    // The reading runs on the IO dispatcher, so the wait for it must be real time; a later reading is waited for 100 ms a call.
    private suspend fun HydrationImpl.reportsCloudOnly(files: Int): Boolean =
        withContext(Dispatchers.Default) { (1..50).any { uploadHealthSnapshot(waitMs = 5_000)?.cloudOnly == files } }

    private fun TestScope.advance(ms: Long) {
        advanceTimeBy(ms)
        runCurrent()
    }

    // ── how often the folder is walked ─────────────────────────────────────────────────────────────

    @Test
    fun `ten minutes of one open and close a minute over 1000 pinned files walk the cache twice at most`() =
        runTest(timeout = REAL_FILE_WORK_BUDGET) {
            val pinned = List(1000) { "/pinned/f$it.txt" }
            val env = env(*pinned.toTypedArray())
            env.db.setPinned(pinned, pinned = true)
            val hydration = hydration(env)
            hydration.sweepCache()

            repeat(10) { minute ->
                hydration.readOnce(pinned[minute])
                advance(60_000)
            }

            println("cache walks in 10 minutes: ${hydration.cacheWalkCount.get()}")
            assertTrue(hydration.cacheWalkCount.get() <= 2, "walks: ${hydration.cacheWalkCount.get()}")
            assertTrue(pinned.all(env::hasCopy), "every pinned copy stays")
        }

    @Test
    fun `a copy nobody announced goes with the walk of the next activity after ten minutes`() =
        runTest {
            val env = env("/a.txt", "/b.txt")
            env.db.setPinned(listOf("/a.txt", "/b.txt"), pinned = true)
            val hydration = hydration(env)
            hydration.sweepCache()
            env.db.setPinned(listOf("/b.txt"), pinned = false)

            hydration.readOnce("/a.txt")
            advance(2 * GRACE)
            assertTrue(env.hasCopy("/b.txt"), "no walk is due yet")

            advance(HydrationImpl.EVICTION_RECONCILE_INTERVAL_MS)
            hydration.readOnce("/a.txt")
            advance(PASS_DELAY)

            assertFalse(env.hasCopy("/b.txt"), "the ten-minute walk is still the safety net")
            assertEquals(2, hydration.cacheWalkCount.get())
        }

    // ── a released copy goes when its grace ends ───────────────────────────────────────────────────

    @Test
    fun `a file read once on an otherwise idle mount goes when its grace ends, without a walk`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            hydration.readOnce("/a.txt")
            advance(GRACE - 1)
            assertTrue(env.hasCopy("/a.txt"), "inside its grace")
            advance(1)

            assertFalse(env.hasCopy("/a.txt"), "its grace is over and nothing else happened on the mount")
            assertEquals(false, env.db.getEntry("/a.txt")?.isHydrated)
            assertEquals(1, hydration.cacheWalkCount.get(), "the start sweep only")
        }

    @Test
    fun `a file hydrated without a handle goes when its grace ends`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            assertIs<HydrateResult.Ok>(hydration.hydrate("/a.txt"))
            advance(GRACE)

            assertFalse(env.hasCopy("/a.txt"))
        }

    @Test
    fun `a file whose client went away without closing it goes when its grace ends`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            assertIs<OpenResult.Ok>(hydration.openForRead("conn", "h1", "/a.txt"))
            hydration.onConnectionClosed("conn")
            advance(GRACE)

            assertFalse(env.hasCopy("/a.txt"))
        }

    @Test
    fun `a written file whose upload outlasts its grace goes once the upload has landed`() =
        runTest {
            val env = env("/a.txt")
            val hydration = hydration(env)
            env.db.setPinned(listOf("/a.txt"), pinned = true)
            hydration.sweepCache()
            env.db.setPinned(listOf("/a.txt"), pinned = false)
            val gate = CompletableDeferred<Unit>().also { env.provider.uploadGate = it }

            hydration.write("/a.txt", "an edit")
            advance(3 * GRACE)
            assertTrue(env.hasCopy("/a.txt"), "the copy is the only one of the edit while its upload runs")

            gate.complete(Unit)
            advance(PASS_DELAY)

            assertEquals("an edit", env.provider.remote.getValue("/a.txt").decodeToString(), "precondition: the edit landed")
            assertFalse(env.hasCopy("/a.txt"))
            assertEquals(1, hydration.cacheWalkCount.get())
        }

    @Test
    fun `a file renamed inside its grace goes from its new name when the grace ends`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt", "/docs/b.txt")

            hydration.readOnce("/a.txt")
            hydration.readOnce("/docs/b.txt")
            assertIs<RenameResult.Ok>(hydration.rename("/a.txt", "/new.txt"))
            assertIs<RenameResult.Ok>(hydration.rename("/docs", "/papers"))
            assertTrue(env.hasCopy("/new.txt") && env.hasCopy("/papers/b.txt"), "precondition: the copies followed")
            advance(GRACE)

            assertFalse(env.hasCopy("/new.txt"))
            assertFalse(env.hasCopy("/papers/b.txt"), "a folder's rename takes what is below it along")
        }

    @Test
    fun `a new file renamed while its upload waits goes from its new name once it has landed`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            val gate = CompletableDeferred<Unit>().also { env.provider.uploadBytesReadGate = it }
            val created = assertIs<CreateResult.Ok>(hydration.create("conn", "h1", "/draft.txt"))
            Files.writeString(created.cachePath, "new bytes")
            assertIs<OpenResult.Ok>(hydration.openForWrite("conn", "h1", "/draft.txt", created.cachePath, baseEtag = null))
            hydration.closeHandle("conn", "h1")
            runCurrent()

            assertIs<RenameResult.Ok>(hydration.rename("/draft.txt", "/final.txt"))
            advance(3 * GRACE)
            assertTrue(env.hasCopy("/final.txt"), "still the only copy")
            gate.complete(Unit)
            advanceUntilIdle()

            assertNotNull(env.db.getEntry("/final.txt")?.remoteId, "precondition: the file landed under its new name")
            assertFalse(env.hasCopy("/final.txt"))
        }

    @Test
    fun `the copy of an edit the provider kept beside a newer version goes too`() =
        runTest {
            val env = env("/doc.txt")
            env.db.setPinned(listOf("/doc.txt"), pinned = true)
            val hydration = hydration(env)
            hydration.sweepCache()
            env.db.setPinned(listOf("/doc.txt"), pinned = false)
            env.provider.keepsBothAs = "/doc 1.txt"

            hydration.write("/doc.txt", "mine")
            runCurrent()
            assertTrue(env.hasCopy("/doc 1.txt"), "precondition: the edit's copy is under the name the provider gave it")
            advance(GRACE)

            assertFalse(env.hasCopy("/doc 1.txt"))
        }

    @Test
    fun `the cloud-only count of the status follows the released copies`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")
            assertTrue(hydration.reportsCloudOnly(0))

            hydration.readOnce("/a.txt")
            advance(GRACE)

            assertTrue(hydration.reportsCloudOnly(1))
        }

    // ── what never goes ────────────────────────────────────────────────────────────────────────────

    @Test
    fun `a file reopened inside its grace stays until the grace of that use ends`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            hydration.readOnce("/a.txt")
            advance(GRACE - 10_000)
            hydration.readOnce("/a.txt")
            advance(GRACE - 1)
            assertTrue(env.hasCopy("/a.txt"), "the second read started a grace of its own")
            advance(1)

            assertFalse(env.hasCopy("/a.txt"))
        }

    @Test
    fun `a use without a handle inside the grace keeps the copy for a grace of its own`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            hydration.readOnce("/a.txt")
            advance(GRACE - 10_000)
            assertIs<HydrateResult.Ok>(hydration.hydrate("/a.txt"))
            advance(GRACE - 1)

            assertTrue(env.hasCopy("/a.txt"))
        }

    @Test
    fun `an open file stays however long it is open, and goes with its last handle`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            assertIs<OpenResult.Ok>(hydration.openForRead("conn", "h1", "/a.txt"))
            hydration.readOnce("/a.txt")
            advance(5 * GRACE)
            assertTrue(env.hasCopy("/a.txt"), "one handle is still open")
            hydration.closeHandle("conn", "h1")
            advance(PASS_DELAY)

            assertFalse(env.hasCopy("/a.txt"))
        }

    @Test
    fun `a file renamed while it is open keeps its copy until that handle closes`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/docs/a.txt", "/other.txt")

            assertIs<OpenResult.Ok>(hydration.openForRead("conn", "h1", "/docs/a.txt"))
            hydration.readOnce("/docs/a.txt")
            assertIs<RenameResult.Ok>(hydration.rename("/docs/a.txt", "/docs/b.txt"))
            assertIs<RenameResult.Ok>(hydration.rename("/docs", "/papers"))
            advance(HydrationImpl.EVICTION_RECONCILE_INTERVAL_MS)
            hydration.readOnce("/other.txt")
            advance(GRACE)
            assertEquals(2, hydration.cacheWalkCount.get(), "precondition: the walk met the file as well")
            assertTrue(env.hasCopy("/papers/b.txt"), "the handle was opened under the first name and still reads this copy")

            hydration.closeHandle("conn", "h1")
            advance(PASS_DELAY)
            assertFalse(env.hasCopy("/papers/b.txt"))
        }

    @Test
    fun `an upload that lands while its renamed file is still open leaves the copy to the open handle`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            val created = assertIs<CreateResult.Ok>(hydration.create("conn", "h1", "/draft.txt"))
            Files.writeString(created.cachePath, "new bytes")
            assertIs<OpenResult.Ok>(hydration.openForWrite("conn", "h1", "/draft.txt", created.cachePath, baseEtag = null))
            advance(PASS_DELAY)
            assertNotNull(env.db.getEntry("/draft.txt")?.remoteId, "precondition: the first save landed")

            assertIs<RenameResult.Ok>(hydration.rename("/draft.txt", "/final.txt"))
            advance(3 * GRACE)

            assertTrue(env.hasCopy("/final.txt"), "the client may still write to it")
        }

    @Test
    fun `a pinned file stays after its grace`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")

            hydration.readOnce("/a.txt")
            env.db.setPinned(listOf("/a.txt"), pinned = true) // inside the grace: the row decides when it ends
            advance(3 * GRACE)

            assertTrue(env.hasCopy("/a.txt"))
        }

    @Test
    fun `a new file whose upload fails keeps its only copy`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            env.provider.uploadFailure = IllegalStateException("the provider is down")
            val created = assertIs<CreateResult.Ok>(hydration.create("conn", "h1", "/new.txt"))
            Files.writeString(created.cachePath, "only here")
            assertIs<OpenResult.Ok>(hydration.openForWrite("conn", "h1", "/new.txt", created.cachePath, baseEtag = null))
            hydration.closeHandle("conn", "h1")

            advanceUntilIdle() // every attempt and every later round of it

            assertNull(env.db.getEntry("/new.txt")?.remoteId, "precondition: it never landed")
            assertFalse(hydration.hasUploadSlot("/new.txt"), "precondition: nothing uploads it any more")
            assertEquals("only here", Files.readString(env.copyOf("/new.txt")))
        }

    @Test
    fun `an edit of a cloud file whose upload fails keeps its only copy`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt")
            env.provider.uploadFailure = IllegalStateException("the provider is down")

            hydration.write("/a.txt", "an edit")
            advanceUntilIdle()

            assertFalse(hydration.hasUploadSlot("/a.txt"), "precondition: nothing uploads it any more")
            assertEquals("an edit", Files.readString(env.copyOf("/a.txt")))
        }

    @Test
    fun `a write nobody handed over keeps its only copy`() =
        runTest {
            val env = env()
            val hydration = hydration(env)
            hydration.sweepCache()
            seedRead(env, "/a.txt", "/b.txt")

            val opened = assertIs<OpenResult.Ok>(hydration.openWriteBegin("conn", "/a.txt", "h1"))
            Files.writeString(opened.cachePath, "an edit")
            hydration.onConnectionClosed("conn") // the client died before its open_write
            hydration.readOnce("/b.txt")
            Files.writeString(env.copyOf("/b.txt"), "bytes no verb announced")
            Files.setLastModifiedTime(env.copyOf("/b.txt"), FileTime.from(Instant.now().plusSeconds(60)))
            advance(3 * GRACE)

            // The edit sits in its staged file, outside the cache the sweep and the budget walk.
            assertEquals("an edit", Files.readString(opened.cachePath))
            assertEquals("bytes no verb announced", Files.readString(env.copyOf("/b.txt")))
        }

    // ── a budget of 0 or more ──────────────────────────────────────────────────────────────────────

    @Test
    fun `a budget of 0 or more keeps a released copy that fits it`() =
        runTest {
            for (budget in listOf(0L, 1_000_000L)) {
                val env = env("/a.txt")
                val hydration = hydration(env, budget)
                hydration.sweepCache()

                hydration.readOnce("/a.txt")
                advanceUntilIdle()

                assertTrue(env.hasCopy("/a.txt"), "budget $budget")
            }
        }

}
