package org.krost.unidrive.hydration

import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * Candidate M1 of archive#1040, the "truncate during a running download" entry point: `open_write_begin` takes neither the
 * path's hydrate lock nor its swap lock. A begun write is staged beside the cache (gkrost/universal-drive-core#1850), so
 * whatever a cold download under way does with the cache copy, the edit is where its writer put it until it is handed over.
 */
class HydrationTruncateDuringDownloadTest {
    @Test
    fun `a truncate while a cold download runs is not overwritten by the finished download`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val stall = MinimalFakeProvider.DownloadStall(partialBytes = 2)
        env.providerForTest.downloadStall = stall
        val read = async { env.hydration.openForRead("conn1", "h1", "/q/f.txt") }
        stall.reached.await() // the download is under way, holding the path's hydrate lock

        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h2")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        stall.gate.complete(Unit)
        read.await()

        assertEquals("my edit", Files.readString(begin.cachePath), "the finished download did not touch the staged edit")
        assertEquals("cloud", Files.readString(env.syncEngine.resolveCachePath("/q/f.txt")), "the download refreshed the readable copy")
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "a begin alone is not an edit of the copy")

        assertIs<OpenResult.Ok>(env.hydration.openForWrite("conn1", "h2", "/q/f.txt", begin.cachePath))
        advanceUntilIdle()

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"), "handed over after the download, the edit is what goes up")
        assertEquals("my edit", Files.readString(env.syncEngine.resolveCachePath("/q/f.txt")), "and the cache copy holds it")
    }

    // gkrost/unidrive-cli#438: a download that fails its integrity check removed the cache copy outside the swap lock and
    // without the edit check: an edit begun meanwhile, whose copy is its only copy, was destroyed.
    @Test
    fun `a download that fails its integrity check does not delete the copy of an edit begun meanwhile`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, verifyIntegrity = true)
        env.providerForTest.hashAlgorithmValue = org.krost.unidrive.HashAlgorithm.Sha256Hex
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "not-the-hash-of-the-bytes")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val stall = MinimalFakeProvider.DownloadStall(partialBytes = 2)
        env.providerForTest.downloadStall = stall
        val read = async { env.hydration.openForRead("conn1", "h1", "/q/f.txt") }
        stall.reached.await()

        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h2")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        stall.gate.complete(Unit)
        assertIs<OpenResult.Failed>(read.await(), "the download itself failed its check")

        assertEquals("my edit", Files.readString(begin.cachePath), "the failed download did not delete the edit's copy")
        assertIs<OpenResult.Ok>(env.hydration.openForWrite("conn1", "h2", "/q/f.txt", begin.cachePath))
        advanceUntilIdle()
        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"), "handed over, the edit goes up")
    }

    @Test
    fun `a download that fails its integrity check does not delete the copy of a row that replaced it meanwhile`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, verifyIntegrity = true)
        env.providerForTest.hashAlgorithmValue = org.krost.unidrive.HashAlgorithm.Sha256Hex
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "not-the-hash-of-the-bytes")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val stall = MinimalFakeProvider.DownloadStall(partialBytes = 2)
        env.providerForTest.downloadStall = stall
        val read = async { env.hydration.openForRead("conn1", "h1", "/q/f.txt") }
        stall.reached.await()

        // The old row goes while its download runs; a created local-only row takes the path and its cache copy is
        // written. The stale download's integrity failure must not touch that replacement's copy: it can be its only one.
        env.stateDb.deleteRow("/q/f.txt")
        env.stateDb.insertLocalOnlyHydratedEntry("/q/f.txt")
        val replacementCache = env.syncEngine.resolveCachePath("/q/f.txt")
        Files.createDirectories(replacementCache.parent)
        Files.writeString(replacementCache, "replacement")

        stall.gate.complete(Unit)
        assertIs<OpenResult.Failed>(read.await(), "the stale download fails its check")

        assertEquals("replacement", Files.readString(replacementCache), "the stale download did not delete the replacement's copy")
    }

    @Test
    fun `a truncate that lands while a finished download takes the cache copy's place keeps its edit apart from it`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val cachePath = env.syncEngine.resolveCachePath("/q/f.txt")
        val fired = AtomicBoolean(false)
        val begin = AtomicReference<OpenResult>()
        val edit = AtomicReference<Thread>()
        // The download asks the provider for its hash algorithm while it writes its row back, after its bytes took the
        // cache copy's place and after its last look at the row. The truncate arrives then, from another thread, as a
        // client's O_TRUNC open does; the download goes on once the truncate returned or waits for the download.
        env.providerForTest.onHashAlgorithm = {
            if (Files.exists(cachePath) && fired.compareAndSet(false, true)) {
                val writer =
                    thread {
                        val result = runBlocking { env.hydration.openWriteBegin("conn2", "/q/f.txt", handleId = "h2") }
                        begin.set(result)
                        if (result is OpenResult.Ok) Files.writeString(result.cachePath, "my edit")
                    }
                edit.set(writer)
                awaitReturnedOrWaiting(writer)
            }
        }

        val read = env.hydration.openForRead("conn1", "h1", "/q/f.txt")
        assertNotNull(edit.get(), "the truncate was sent while the download wrote its row back").join(10_000)

        // The row the download wrote back claims the copy it installed as a complete cloud copy: the read is whole, and
        // the begun edit is not in that copy.
        assertIs<OpenResult.Ok>(read)
        assertEquals("cloud", Files.readString(cachePath), "the download's copy is what the read served")
        val begun = assertIs<OpenResult.Ok>(begin.get())
        assertEquals("my edit", Files.readString(begun.cachePath), "the edit is in its staged file, not in the copy")
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "nothing is owed before the hand-over")

        // Handed over: the edit takes the cache path, is noted from the version it began from, and goes up.
        assertIs<OpenResult.Ok>(env.hydration.openForWrite("conn2", "h2", "/q/f.txt", begun.cachePath))
        advanceUntilIdle()
        assertEquals("my edit", Files.readString(cachePath), "the cache copy holds the edit")
        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
    }

    // Until [writer] has returned, or its runBlocking has parked: its coroutine waits for something the download holds.
    private fun awaitReturnedOrWaiting(writer: Thread) {
        val deadline = System.nanoTime() + 10_000_000_000L
        while (writer.isAlive && System.nanoTime() < deadline) {
            val parked = writer.state == Thread.State.WAITING || writer.state == Thread.State.TIMED_WAITING
            if (parked && writer.stackTrace.any { it.methodName == "joinBlocking" }) return
            Thread.sleep(5)
        }
    }

    @Test
    fun `a download that nobody interrupted still lands and ends in a clean row`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")

        val read = env.hydration.openForRead("conn1", "h1", "/q/f.txt")

        assertIs<OpenResult.Ok>(read)
        assertEquals("cloud", Files.readString(read.cachePath))
        assertEquals(null, env.stateDb.editBaseOf("/q/f.txt"))
    }
}
