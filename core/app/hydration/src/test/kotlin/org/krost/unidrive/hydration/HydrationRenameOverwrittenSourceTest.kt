package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1623: another device overwrites a file between the last poll and a rename through the mount. On S3 a
 * rename is a copy to the new key, which carried the other device's bytes; the row took the copy's ETag, the next poll read "no
 * change", and the mount served the old local bytes as current for good. The move now names the version the row records, and the
 * provider ([MemProvider], keyed by path as S3 is) refuses it for another one.
 */
class HydrationRenameOverwrittenSourceTest {
    private class Env {
        val provider = MemProvider().apply { deleteByKeyId = true }
        val db = StateDatabase(dbPath = TestScratch.directory("ud-1623-db").resolve("state.db"), inMemory = true).also { it.initialize() }
        val engine: MountHost =
            testHost(
                provider = provider,
                db = db,
                syncRoot = TestScratch.directory("ud-1623-sync"),
                cacheRoot = TestScratch.directory("ud-1623-cache"),
            )
        val mount: MountEngine = MountEngine.over(engine)

        fun store(
            path: String,
            content: String,
            etag: String?,
        ) {
            provider.seed(path, content.toByteArray())
            // An S3 listing: the ETag as the version, no content hash.
            provider.items[path] = provider.items.getValue(path).copy(hash = null, version = etag)
        }

        fun cached(path: String): String = Files.readString(engine.resolveCachePath(path))
    }

    private suspend fun TestScope.hydrated(etag: String?): Pair<Env, HydrationImpl> {
        val env = Env()
        env.provider.seedFolder("/R")
        env.store("/R/x.bin", "ours", etag)
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(HydrateResult.Ok, hydration.hydrate("/R/x.bin"))
        assertEquals("ours", env.cached("/R/x.bin"), "precondition: the local copy holds the bytes of the last poll")
        return env to hydration
    }

    @Test
    fun `a rename whose source another device overwrote is refused, and the next poll brings the other device's bytes`() = runTest {
        val (env, hydration) = hydrated(etag = "etag-ours")
        env.store("/R/x.bin", "the other device's", "etag-theirs")

        assertIs<RenameResult.Failed>(hydration.rename("/R/x.bin", "/R/y.bin"))

        assertEquals(listOf<String?>("etag-ours"), env.provider.moveIfMatch, "the move names the version the row records")
        assertEquals("the other device's", env.provider.remote.getValue("/R/x.bin").decodeToString(), "the source stays")
        assertFalse("/R/y.bin" in env.provider.items)
        assertNull(env.db.getEntry("/R/y.bin"))

        env.mount.enumerateRemoteIntoState(reset = false)
        assertEquals("etag-theirs", assertNotNull(env.db.getEntry("/R/x.bin")).remoteVersion)
        assertEquals(HydrateResult.Ok, hydration.hydrate("/R/x.bin"))
        assertEquals("the other device's", env.cached("/R/x.bin"), "the stale copy is not served as current")

        // The refusal leaves nothing behind: the rename goes through once the row knows the other device's version.
        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/y.bin"))
        assertEquals("the other device's", env.cached("/R/y.bin"))
    }

    @Test
    fun `a source nobody touched is renamed under the row's version`() = runTest {
        val (env, hydration) = hydrated(etag = "etag-ours")

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/y.bin"))

        assertEquals(listOf<String?>("etag-ours"), env.provider.moveIfMatch)
        assertEquals("ours", env.cached("/R/y.bin"))
    }

    @Test
    fun `a row without a recorded version is renamed without a precondition`() = runTest {
        val (env, hydration) = hydrated(etag = null)

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/y.bin"))

        assertEquals(listOf<String?>(null), env.provider.moveIfMatch)
    }

    // A folder rename copies many objects and names no version. A row below it keeps the version it had, so an object overwritten
    // before the rename still reads as changed at the next poll.
    @Test
    fun `a file overwritten below a renamed folder reads as changed at the next poll`() = runTest {
        val (env, hydration) = hydrated(etag = "etag-ours")
        env.store("/R/x.bin", "the other device's", "etag-theirs")

        assertEquals(RenameResult.Ok, hydration.rename("/R", "/S"))
        assertEquals(listOf<String?>(null), env.provider.moveIfMatch)
        assertEquals("etag-ours", assertNotNull(env.db.getEntry("/S/x.bin")).remoteVersion)

        env.mount.enumerateRemoteIntoState(reset = false)
        assertEquals(HydrateResult.Ok, hydration.hydrate("/S/x.bin"))
        assertEquals("the other device's", env.cached("/S/x.bin"))
    }

    // The upload of a new file lands at its old name while a rename runs, and the engine moves the item after it.
    private suspend fun TestScope.renamedWhileUploading(env: Env) {
        env.provider.uploadsNameVersion = true
        val gate = CompletableDeferred<Unit>().also { env.provider.uploadBytesReadGate = it }
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        hydration.create("c", "create", "/a.txt")
        val cache = env.engine.resolveCachePath("/a.txt")
        Files.createDirectories(cache.parent)
        Files.writeString(cache, "ours")
        assertIs<OpenResult.Ok>(hydration.openForWrite("c", "h", "/a.txt", cache))
        runCurrent()
        assertEquals(RenameResult.Ok, hydration.rename("/a.txt", "/b.txt"))
        gate.complete(Unit)
        advanceUntilIdle()
    }

    @Test
    fun `an upload that landed at the old name is moved under the version it landed as`() = runTest {
        val env = Env()
        renamedWhileUploading(env)

        assertEquals(listOf<String?>("etag-1"), env.provider.moveIfMatch)
        assertEquals("id-/b.txt", assertNotNull(env.db.getEntry("/b.txt")).remoteId)
    }

    @Test
    fun `an upload overwritten at the old name before its move keeps both, the local bytes still owed`() = runTest {
        val env = Env()
        env.provider.beforeMove = { env.store(it, "the other device's", "etag-theirs") }
        renamedWhileUploading(env)

        assertEquals("the other device's", env.provider.remote.getValue("/a.txt").decodeToString(), "the other device's file stays")
        assertFalse("/b.txt" in env.provider.items)
        val row = assertNotNull(env.db.getEntry("/b.txt"))
        assertTrue(row.isPendingUpload, "the local bytes are still to be uploaded: $row")
        assertEquals("ours", env.cached("/b.txt"))
    }

    // The upload wrote the row between the rename's read of it and its repath (gkrost/unidrive-cli#584): the row carries the id.
    @Test
    fun `an item moved after its row was repathed is moved under the row's version`() = runTest {
        val env = Env()
        env.store("/a.txt", "ours", "etag-ours")
        env.mount.enumerateRemoteIntoState(reset = false)
        env.db.renamePrefix("/a.txt", "/b.txt")

        assertTrue(env.mount.moveItemOfRepathedRow("/a.txt", "/b.txt"))

        assertEquals(listOf<String?>("etag-ours"), env.provider.moveIfMatch)
    }
}
