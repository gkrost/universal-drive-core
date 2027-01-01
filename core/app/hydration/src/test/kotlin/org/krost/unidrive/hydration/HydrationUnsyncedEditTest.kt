package org.krost.unidrive.hydration

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * An edit in the cache copy of a cloud-backed file that the cloud has not seen yet (archive#1070, archive#1069, and the
 * candidate M1 of archive#1040): the mount remembers it, with the cloud version it started from, until an upload
 * lands, so that no replay or read loses it and no replay overwrites a newer cloud version.
 *
 * A begun write is staged beside the cache and only `open_write` puts it at the cache path (gkrost/universal-drive-core#1850):
 * an edit is owed from its hand-over, never from its begin.
 */
class HydrationUnsyncedEditTest {
    private fun writeCache(env: HydrationTestEnv, path: String, content: String) {
        val cache = env.syncEngine.resolveCachePath(path)
        Files.createDirectories(cache.parent)
        Files.writeString(cache, content)
    }

    // The client's O_TRUNC open of [path], the bytes it writes through the handle, and their hand-over, whose upload
    // never ran: the daemon stopped, or the client died.
    private suspend fun writeAndHandOver(env: HydrationTestEnv, path: String, content: String, baseEtag: String? = null) {
        val begin = env.hydration.openWriteBegin("conn1", path, handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, content)
        assertIs<OpenResult.Ok>(env.hydration.openForWrite("conn1", "h1", path, begin.cachePath, baseEtag))
        env.hydration.closeHandle("conn1", "h1")
    }

    // archive#1070: open_write_begin leaves the row of a cloud-only file unhydrated; the handed-over edit is what the replay sends.
    @Test
    fun `an edit handed over on a never-hydrated cloud row is replayed after a restart`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        writeAndHandOver(env, "/q/f.txt", "my edit")
        first.cancel()

        val second = env.reopened(this)
        assertEquals(1, second.replayPendingUploads(), "the handed-over bytes are owed to the cloud")
        advanceUntilIdle()

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
    }

    // gkrost/universal-drive-core#1850: a begin whose hand-over never came is nobody's save. Nothing sends it, and the
    // cloud's version stands; the bytes stay where its writer left them, for recovery.
    @Test
    fun `a begun write nobody handed over is not replayed after a restart`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "")
        env.hydration.closeHandle("conn1", "h1")

        assertEquals(0, env.hydration.replayPendingUploads(), "nothing was handed over")
        advanceUntilIdle()

        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"), "the cloud's file is not emptied")
        assertEquals("", Files.readString(begin.cachePath), "the bytes stay staged")
    }

    // archive#1070: after a failed ladder the cache copy is the only copy of the edit; a read must not download over it.
    @Test
    fun `a failed upload of an edit begun on a never-hydrated row leaves the bytes to read, not to download over`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, maxUploadAttempts = 1)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        env.syncEngine.failUploads(999)
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath)
        advanceUntilIdle()
        env.hydration.closeHandle("conn1", "h1")
        assertNotNull(env.stateDb.lastErrorAt("/q/f.txt"), "the ladder failed")

        val read = env.hydration.openForRead("conn1", "h2", "/q/f.txt")

        assertIs<OpenResult.Ok>(read)
        assertEquals("my edit", Files.readString(read.cachePath), "the edit is read back from the cache")
        assertEquals(0, env.syncEngine.downloadAttempts(), "nothing is downloaded over the only copy of the edit")
    }

    @Test
    fun `dehydrate refuses the only copy of a failed cloud-backed edit`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, maxUploadAttempts = 1)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        env.syncEngine.failUploads(999)
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath)
        advanceUntilIdle()
        env.hydration.closeHandle("conn1", "h1")
        assertNotNull(env.stateDb.lastErrorAt("/q/f.txt"))
        assertNotNull(env.stateDb.editBaseOf("/q/f.txt"))
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")

        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/q/f.txt"))
        assertEquals("my edit", Files.readString(cache), "dehydrate must not delete the only copy")
        assertNotNull(env.stateDb.editBaseOf("/q/f.txt"), "the edit remains marked for replay")
    }

    // archive#1069: the replay used the row's CURRENT remote hash as the write token. A poll that delivered another
    // device's version after the edit was handed over moves it, and the replay then overwrote that version.
    @Test
    fun `the replay does not send an edit over a cloud version that arrived after the edit was handed over`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
        )
        writeAndHandOver(env, "/q/f.txt", "my edit")
        first.cancel() // the daemon stopped with the upload owed
        val second = env.reopened(this)
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { second.events.collect { events.add(it) } }
        yield()
        env.stateDb.mergeRemoteVersion("/q/f.txt", "v2") // the poll: another device wrote v2

        assertEquals(0, second.replayPendingUploads(), "the edit started from v1, the cloud holds v2")
        advanceUntilIdle()

        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"), "the newer cloud version is not overwritten")
        assertEquals("my edit", Files.readString(cache), "the edit survives in the cache")
        assertNotNull(env.stateDb.lastErrorAt("/q/f.txt"), "the row shows the edit as not uploaded")
        assertTrue(
            events.filterIsInstance<HydrationEvent.Failed>().any { it.error is HydrationError.Conflict },
            "the refusal is reported as a conflict",
        )
        collector.cancel()
    }

    // The same poll before the hand-over: the row's token moved since the begin, and the write is refused before it
    // touches the cache; its bytes are kept beside it, and nothing is owed.
    @Test
    fun `a hand-over after a poll moved the row's version is refused and nothing of it reaches the cache`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
        )
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        env.stateDb.mergeRemoteVersion("/q/f.txt", "v2") // the poll: another device wrote v2

        assertEquals(OpenResult.Failed(HydrationError.Conflict), env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath))
        advanceUntilIdle()

        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"), "the newer cloud version is not overwritten")
        assertEquals("v1 bytes", Files.readString(cache), "the cache copy was not replaced by a refused edit")
        assertEquals("my edit", Files.readString(begin.cachePath), "the refused bytes are kept for recovery")
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "nothing is owed")
        assertEquals(0, env.hydration.replayPendingUploads(), "and nothing is replayed at a start")
    }

    @Test
    fun `the replay sends an edit with the version it started from when the cloud has not moved`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
        )
        writeAndHandOver(env, "/q/f.txt", "my edit")
        first.cancel()

        val second = env.reopened(this)
        assertEquals(1, second.replayPendingUploads())
        advanceUntilIdle()

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
        assertEquals("v1", env.syncEngine.lastUploadIfMatch(), "the write token is the version the edit started from")
    }

    // archive#511: for a provider with write tokens of its own (OneDrive's eTag) the edit is noted with the row's version at
    // its hand-over, and the replay hands exactly that version to the provider as If-Match.
    @Test
    fun `the replay sends an edit with the provider version it started from`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first, providerId = "onedrive", reportsItemVersions = true)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
            remoteVersion = "\"{F},1\"",
        )
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "a begin notes nothing")
        env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath)
        assertEquals("\"{F},1\"", env.stateDb.editBaseOf("/q/f.txt"), "the edit is noted at its hand-over, from the row's write token")
        first.cancel()

        val second = env.reopened(this)
        assertEquals(1, second.replayPendingUploads())
        advanceUntilIdle()

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
        assertEquals("\"{F},1\"", env.syncEngine.lastUploadIfMatch(), "the write is conditional on the version the edit started from")
    }

    @Test
    fun `the replay does not send an edit over a provider version that arrived after the edit began`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first, providerId = "onedrive", reportsItemVersions = true)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
            remoteVersion = "\"{F},1\"",
        )
        writeAndHandOver(env, "/q/f.txt", "my edit")
        first.cancel()
        val second = env.reopened(this)
        // The poll: the item has a new version; its content hash happens to read the same.
        env.stateDb.mergeRemoteVersion("/q/f.txt", "v1", "\"{F},2\"")

        assertEquals(0, second.replayPendingUploads(), "the edit started from version 1, the cloud holds version 2")
        advanceUntilIdle()

        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"), "the newer cloud version is not overwritten")
        assertEquals("my edit", Files.readString(cache), "the edit survives in the cache")
    }

    @Test
    fun `an edit noted with the content hash before the row had a version is still replayed, unconditionally`() = runTest {
        val first = CoroutineScope(coroutineContext + Job())
        val env = HydrationTestEnv(recoveryUploadScope = first, providerId = "onedrive", reportsItemVersions = true)
        writeCache(env, "/q/f.txt", "v1 bytes")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = Files.size(cache),
            remoteHash = "v1",
        )
        writeAndHandOver(env, "/q/f.txt", "my edit") // noted as "v1", the hash: the row has no version yet
        first.cancel()
        val second = env.reopened(this)
        env.stateDb.mergeRemoteVersion("/q/f.txt", "v1", "\"{F},1\"") // a delivery brings the version, same content

        assertEquals(1, second.replayPendingUploads(), "the cloud still holds the content the edit started from")
        advanceUntilIdle()

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
        assertNull(env.syncEngine.lastUploadIfMatch(), "a content hash is never sent as the provider's If-Match")
    }

    // M1 of archive#1040: a warm copy was one whose size equals the row's remote size; an edit of another size was
    // downloaded over by the next read.
    @Test
    fun `a read does not download over an unsynced edit of another size`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        writeCache(env, "/q/f.txt", "12345")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = 5L,
            remoteHash = "v1",
        )
        env.syncEngine.seedRemoteContent("/q/f.txt", "12345")
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "8 bytes!")
        env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath) // queued behind this test's scheduler

        val read = env.hydration.openForRead("conn1", "h2", "/q/f.txt")

        assertIs<OpenResult.Ok>(read)
        assertEquals("8 bytes!", Files.readString(read.cachePath))
        assertEquals(0, env.syncEngine.downloadAttempts(), "the edit is the copy of record")
    }

    // A begin while the readable copy is clean: the read serves that copy, whatever the staged edit's size.
    @Test
    fun `a read while an edit of another size is only begun serves the readable copy`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        writeCache(env, "/q/f.txt", "12345")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        env.stateDb.insertUploadedRow(
            "/q/f.txt",
            mtime = Files.getLastModifiedTime(cache).toMillis(),
            size = 5L,
            remoteHash = "v1",
        )
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "8 bytes!")

        val read = env.hydration.openForRead("conn1", "h2", "/q/f.txt")

        assertIs<OpenResult.Ok>(read)
        assertEquals("12345", Files.readString(read.cachePath), "the cloud's copy, not the staged edit")
        assertEquals(0, env.syncEngine.downloadAttempts())
    }

    @Test
    fun `a handed-over edit with a stale client base is refused and keeps its bytes out of the cache`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        env.syncEngine.seedRemoteContent("/q/f.txt", "cloud")
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        env.stateDb.mergeRemoteVersion("/q/f.txt", "v2")
        Files.writeString(begin.cachePath, "my edit")

        // The client's hand-over, with the version it saw (v1): the cloud has v2 now.
        val close = env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath, baseEtag = "v1")

        assertEquals(OpenResult.Failed(HydrationError.Conflict), close)
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "a refused write owes nothing")
        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"))
        assertEquals("my edit", Files.readString(begin.cachePath), "the refused edit is kept for recovery")
        assertEquals(0, env.hydration.replayPendingUploads())
        advanceUntilIdle()
        assertNull(env.syncEngine.remoteContentSeen("/q/f.txt"), "and no start sends it over v2")
    }

    @Test
    fun `an edit ends when its upload lands`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "my edit")
        assertIs<OpenResult.Ok>(env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath, baseEtag = "v1"))
        advanceUntilIdle()
        env.hydration.closeHandle("conn1", "h1")

        assertEquals("my edit", env.syncEngine.remoteContentSeen("/q/f.txt"))
        assertEquals("v1", env.syncEngine.lastUploadIfMatch())
        assertNull(env.stateDb.editBaseOf("/q/f.txt"), "the upload landed: the cache copy is the cloud's")
    }

    // An upload that lands while the client writes again through its open handle: what was sent is the cloud's, the new
    // bytes are a new edit. The handle's fd followed the published file, so the write lands in the cache copy.
    @Test
    fun `a write that lands during an upload stays noted, from the version the upload stored`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        val gate = kotlinx.coroutines.CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate)
        env.stateDb.insertUnhydratedEntry("/q/f.txt", remoteSize = 5, remoteHash = "v1")
        val begin = env.hydration.openWriteBegin("conn1", "/q/f.txt", handleId = "h1")
        assertIs<OpenResult.Ok>(begin)
        Files.writeString(begin.cachePath, "first")
        val cache = env.syncEngine.resolveCachePath("/q/f.txt")
        val handed = env.hydration.openForWrite("conn1", "h1", "/q/f.txt", begin.cachePath)
        assertIs<OpenResult.Ok>(handed)
        assertEquals(cache, handed.cachePath, "the bytes are at the cache path now")
        advanceUntilIdle() // parked inside the provider, the stats of "first" taken
        Files.write(cache, "first, and more".toByteArray())
        gate.complete(Unit)
        advanceUntilIdle()

        assertEquals("15", env.stateDb.editBaseOf("/q/f.txt"), "noted from the version just stored (the fake's hash is the size)")
    }
}
