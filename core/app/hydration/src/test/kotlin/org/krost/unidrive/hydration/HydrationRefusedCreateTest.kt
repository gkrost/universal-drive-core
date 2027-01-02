package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1870: another device's file has the name a create was refused for. The provider proves no
 * content and the two files have the same size, so a delete or rename here must leave the other file alone.
 */
class HydrationRefusedCreateTest {
    private class RefusingProvider : MemProvider() {
        var refusalGate: CompletableDeferred<Unit>? = null
        var failMetadataOnce = false

        override suspend fun getMetadata(path: String): CloudItem {
            if (failMetadataOnce) throw java.io.IOException("no answer").also { failMetadataOnce = false }
            return super.getMetadata(path)
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            refusalGate?.await()
            if (existingRemoteId == null && remotePath in items) throw RemoteConflictException("'$remotePath' is taken")
            return super.upload(localPath, remotePath, existingRemoteId, ifMatchETag, onProgress)
        }
    }

    private class Daemon(
        val base: Path,
        val provider: RefusingProvider,
        uploads: CoroutineScope = CoroutineScope(Dispatchers.Default),
    ) {
        val db = StateDatabase(base.resolve("state.db")).also { it.initialize() }
        val engine =
            testHost(
                provider = provider,
                db = db,
                syncRoot = Files.createDirectories(base.resolve("root")),
                cacheRoot = base.resolve("cache"),
                cacheKey = "profile",
            )
        val hydration = HydrationImpl(engine, db, recoveryUploadScope = uploads, maxUploadAttempts = 1, failedReplayDelayMs = 0)

        fun cache(path: String): Path = engine.resolveCachePath(path)

        suspend fun write(
            path: String,
            content: String,
        ) {
            val created = assertIs<CreateResult.Ok>(hydration.create("c", "h-$path", path))
            Files.writeString(created.cachePath, content)
            hydration.closeHandle("c", "h-$path")
        }

        suspend fun refusedCreate(
            path: String,
            mine: String = "mine",
            theirs: String = "them",
            baseEtag: String? = null,
        ) {
            write(path, mine)
            provider.seed(path, theirs.toByteArray())
            assertFailsWith<RemoteConflictException> { engine.mount.uploadFromCache(path, cache(path), baseEtag) }
        }

        fun assertTheirsIsAt(
            path: String,
            content: String = "them",
        ) {
            assertEquals(emptyList(), provider.deleted, "nothing was deleted in the cloud")
            assertEquals(content, provider.remote[path]?.decodeToString(), "the other device's file is where it was")
        }
    }

    private fun daemon(name: String) = Daemon(TestScratch.directory("refused-create-$name"), RefusingProvider())

    @Test
    fun `an unlink after a refused create leaves the other device's file of the same size`() =
        runTest {
            val d = daemon("unlink")
            d.refusedCreate("/new.txt")

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/new.txt"))

            d.assertTheirsIsAt("/new.txt")
            assertNull(d.db.getEntry("/new.txt"), "the local file is gone")
            assertTrue(Files.notExists(d.cache("/new.txt")))
        }

    @Test
    fun `a refused write of a never-uploaded file with a base etag counts as a refused create`() =
        runTest {
            val d = daemon("base-etag")
            d.refusedCreate("/new.txt", baseEtag = "of-a-file-that-is-gone")

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/new.txt"))

            d.assertTheirsIsAt("/new.txt")
        }

    @Test
    fun `a rename after a refused create moves only the local file`() =
        runTest {
            val d = daemon("rename")
            d.refusedCreate("/new.txt")

            assertEquals(RenameResult.Ok, d.hydration.rename("/new.txt", "/mine.txt"))

            d.assertTheirsIsAt("/new.txt")
            assertNull(d.db.getEntry("/new.txt"))
            assertNull(assertNotNull(d.db.getEntry("/mine.txt")).remoteId, "its own upload is still owed")
            assertEquals("mine", Files.readString(d.cache("/mine.txt")))
        }

    @Test
    fun `a replace over the refused file leaves the other device's file`() =
        runTest {
            val d = daemon("replace")
            d.refusedCreate("/new.txt")
            d.write("/temp.txt", "save")

            assertEquals(RenameResult.Ok, d.hydration.rename("/temp.txt", "/new.txt", replace = true))

            d.assertTheirsIsAt("/new.txt")
            assertEquals("save", Files.readString(d.cache("/new.txt")))
        }

    @Test
    fun `the refusal is remembered by the next start`() =
        runTest {
            val first = daemon("restart")
            first.refusedCreate("/new.txt")
            first.db.close()
            val next = Daemon(first.base, first.provider)

            assertEquals(UnlinkResult.Ok, next.hydration.unlink("/new.txt"))

            next.assertTheirsIsAt("/new.txt")
        }

    @Test
    fun `a name refused by the client and cleared again does not make the other file the row's own`() =
        runTest {
            val d = daemon("name")
            d.refusedCreate("/new.txt")
            assertEquals(RefuseNameResult.Ok, d.hydration.refuseName("/new.txt", null))
            assertTrue(d.hydration.clearNameRefusal("/new.txt"))

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/new.txt"))

            d.assertTheirsIsAt("/new.txt")
        }

    @Test
    fun `an empty file of the other device stays when the refused file has no cache copy left`() =
        runTest {
            val d = daemon("no-copy")
            d.refusedCreate("/new.txt", theirs = "")
            Files.delete(d.cache("/new.txt"))

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/new.txt"))

            d.assertTheirsIsAt("/new.txt", "")
        }

    @Test
    fun `a create refused after its folder was renamed is remembered under the new path`() =
        runTest {
            val d = daemon("folder")
            d.provider.seedFolder("/old")
            MountEngine.over(d.engine).enumerateRemoteIntoState(false)
            d.write("/old/new.txt", "mine")
            d.provider.seed("/old/new.txt", "them".toByteArray())
            val gate = CompletableDeferred<Unit>().also { d.provider.refusalGate = it }
            val upload = async { runCatching { d.engine.mount.uploadFromCache("/old/new.txt", d.cache("/old/new.txt")) } }
            runCurrent()
            assertEquals(RenameResult.Ok, d.hydration.rename("/old", "/moved"))
            d.provider.seed("/old/new.txt", "them".toByteArray())
            gate.complete(Unit)
            assertIs<RemoteConflictException>(upload.await().exceptionOrNull())

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/moved/new.txt"))

            d.assertTheirsIsAt("/moved/new.txt")
        }

    @Test
    fun `an upload that landed without its answer is still deleted with its row`() =
        runTest {
            val d = daemon("ghost")
            d.write("/new.txt", "mine")
            d.provider.seed("/new.txt", "mine".toByteArray())

            assertEquals(UnlinkResult.Ok, d.hydration.unlink("/new.txt"))

            assertEquals(listOf("/new.txt"), d.provider.deleted, "no create was refused: the item counts as the row's own")
        }

    private suspend fun TestScope.restarted(before: Daemon): Daemon {
        before.db.close()
        val next = Daemon(before.base, before.provider, backgroundScope)
        next.hydration.replayPendingUploads()
        advanceUntilIdle()
        runCurrent()
        return next
    }

    @Test
    fun `a restart does not send a refused create again, also when the name is free by then`() =
        runTest {
            val d = daemon("replay")
            d.refusedCreate("/new.txt")
            d.provider.items.remove("/new.txt")
            d.provider.remote.remove("/new.txt")

            val next = restarted(d)

            assertEquals(emptySet(), next.provider.remote.keys, "the client was told conflict and has kept the bytes elsewhere")
            assertNotNull(next.db.getEntry("/new.txt"), "the row and its copy stay")
            assertEquals("mine", Files.readString(next.cache("/new.txt")))
        }

    @Test
    fun `a restart sends a refused file that was renamed since`() =
        runTest {
            val d = daemon("replay-renamed")
            d.refusedCreate("/new.txt")
            assertEquals(RenameResult.Ok, d.hydration.rename("/new.txt", "/mine.txt"))

            val next = restarted(d)

            assertEquals("mine", next.provider.remote["/mine.txt"]?.decodeToString(), "no create was refused for the new name")
            next.assertTheirsIsAt("/new.txt")
        }

    @Test
    fun `a restart asks again when nobody could say whose item it is`() =
        runTest {
            val d = daemon("replay-unanswered")
            d.provider.failMetadataOnce = true
            d.refusedCreate("/new.txt")
            d.provider.items.remove("/new.txt")

            val next = restarted(d)

            assertEquals("mine", next.provider.remote["/new.txt"]?.decodeToString())
        }

    @Test
    fun `the end of a pause does not send a refused create again`() =
        runTest {
            val first = daemon("resume")
            first.refusedCreate("/new.txt")
            first.db.markUploadFailed("/new.txt", java.time.Instant.now())
            first.db.close()
            first.provider.items.remove("/new.txt")
            first.provider.remote.remove("/new.txt")
            val d = Daemon(first.base, first.provider, backgroundScope)

            d.hydration.pause.pause("test", auto = false)
            d.hydration.pause.resume()
            advanceUntilIdle()
            runCurrent()

            assertEquals(emptySet(), d.provider.remote.keys)
        }

    @Test
    fun `a restart sends bytes written after the refusal`() =
        runTest {
            val d = daemon("replay-edited")
            d.refusedCreate("/new.txt")
            d.provider.items.remove("/new.txt")
            Files.writeString(d.cache("/new.txt"), "written later")

            val next = restarted(d)

            assertEquals("written later", next.provider.remote["/new.txt"]?.decodeToString())
        }

    @Test
    fun `a restart sends the client's own retry that a stop cut off`() =
        runTest {
            val first = daemon("replay-retry")
            first.refusedCreate("/new.txt")
            first.db.close()
            first.provider.items.remove("/new.txt")
            first.provider.remote.remove("/new.txt")
            val second = Daemon(first.base, first.provider, backgroundScope)
            first.provider.refusalGate = CompletableDeferred()
            assertIs<OpenResult.Ok>(second.hydration.openForWrite("c", "again", "/new.txt", second.cache("/new.txt")))
            runCurrent()
            first.provider.refusalGate = null

            val next = restarted(second)

            assertEquals("mine", next.provider.remote["/new.txt"]?.decodeToString())
        }
}
