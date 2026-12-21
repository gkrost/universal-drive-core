package org.krost.unidrive.hydration

import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1599: a folder renamed through the mount on a provider that keys its items by their path (S3: a
 * folder moves key by key, and every item below it gets the key of its new path). The folder row and every row below it take
 * the new keys at once, derived from the new prefix; a rename the daemon stopped after its cloud move rolls forward at the next
 * start. A drive whose ids stay with the item (OneDrive, Internxt) keeps every id.
 */
class HydrationFolderRenamePathKeysTest {
    private class Env(
        val dbFile: Path = TestScratch.directory("ud-1599-db").resolve("state.db"),
        private val cacheRoot: Path = TestScratch.directory("ud-1599-cache"),
        val provider: MemProvider = MemProvider().apply { deleteByKeyId = true },
    ) {
        val db = StateDatabase(dbPath = dbFile).also { it.initialize() }
        val engine: MountHost = testHost(provider = provider, db = db, syncRoot = TestScratch.directory("ud-1599-sync"), cacheRoot = cacheRoot)
        val mount: MountEngine = MountEngine.over(engine)

        fun hydration(scope: TestScope) = HydrationImpl(engine, db, recoveryUploadScope = scope)

        fun restart(): Env {
            db.close()
            return Env(dbFile, cacheRoot, provider)
        }

        fun id(path: String) = db.getEntry(path)?.remoteId

        // Makes the write of one row's id fail, as an interruption right after the folder's prefix moved would stop the rename there.
        fun failRekeyOf(oldId: String) = sql("CREATE TRIGGER stop_rekey BEFORE UPDATE OF remote_id ON sync_entries WHEN OLD.remote_id = '$oldId' BEGIN SELECT RAISE(ABORT, 'stopped'); END")

        fun healRekey() = sql("DROP TRIGGER IF EXISTS stop_rekey")

        private fun sql(statement: String) =
            java.sql.DriverManager.getConnection("jdbc:sqlite:$dbFile").use { c -> c.createStatement().use { it.execute(statement) } }
    }

    private val tree = listOf("/R/D", "/R/D/x.bin", "/R/D/sub", "/R/D/sub/y.bin")

    private suspend fun Env.seedTree() {
        provider.seedFolder("/R")
        provider.seedFolder("/R/D")
        provider.seed("/R/D/x.bin", "x bytes".toByteArray())
        provider.seedFolder("/R/D/sub")
        provider.seed("/R/D/sub/y.bin", "y bytes".toByteArray())
        assertTrue(mount.enumerateRemoteIntoState(reset = false).ok)
    }

    private fun renamed(path: String) = "/R/E" + path.removePrefix("/R/D")

    @Test
    fun `a folder renamed on a path-keyed drive re-keys its row and every row below it`() = runTest {
        val env = Env()
        env.seedTree()
        val rows = env.db.getEntryCount()

        assertEquals(RenameResult.Ok, env.hydration(this).rename("/R/D", "/R/E"))

        for (path in tree) assertEquals("id-${renamed(path)}", env.id(renamed(path)), "${renamed(path)} carries its new key")
        assertEquals(rows, env.db.getEntryCount(), "the same rows, re-keyed in place")
    }

    @Test
    fun `rm -rf right after a folder rename on a path-keyed drive deletes by the live keys`() = runTest {
        val env = Env()
        env.seedTree()
        val hydration = env.hydration(this)
        assertEquals(RenameResult.Ok, hydration.rename("/R/D", "/R/E"))

        // rm -rf: readdir, unlink every file, then a plain rmdir of each folder, the deepest first.
        assertEquals(listOf("sub", "x.bin"), assertIs<ListResult.Ok>(hydration.list("/R/E")).entries.map { it.path.substringAfterLast('/') }.sorted())
        assertEquals(UnlinkResult.Ok, hydration.unlink("/R/E/sub/y.bin"))
        assertEquals(UnlinkResult.Ok, hydration.unlink("/R/E/x.bin"))
        testScheduler.advanceUntilIdle()
        assertEquals(RmdirResult.Ok, hydration.rmdir("/R/E/sub", recursive = false))
        assertEquals(RmdirResult.Ok, hydration.rmdir("/R/E", recursive = false))

        assertEquals(setOf("/R"), env.provider.items.keys, "every key of the renamed tree is gone from the drive")
    }

    @Test
    fun `a folder renamed on a drive whose ids stay keeps every id below it`() = runTest {
        val env = Env(provider = MemProvider().apply { keepIdsOnMove = true })
        env.seedTree()

        assertEquals(RenameResult.Ok, env.hydration(this).rename("/R/D", "/R/E"))

        for (path in tree) assertEquals("id-$path", env.id(renamed(path)), "${renamed(path)} keeps the id of its item")
    }

    @Test
    fun `a folder rename stopped after its cloud move on a path-keyed drive rolls forward at the next start`() = runTest {
        val env = Env()
        env.seedTree()
        env.provider.stopAfterMove = true
        runCatching { env.hydration(this).rename("/R/D", "/R/E") }
        env.provider.stopAfterMove = false
        assertEquals("id-/R/D", env.id("/R/D"), "precondition: the row stayed at the old path")

        val restarted = env.restart()
        restarted.hydration(this).replayPendingUploads()

        assertNull(restarted.db.getEntry("/R/D"), "the row followed the cloud's move")
        for (path in tree) assertEquals("id-${renamed(path)}", restarted.id(renamed(path)), "${renamed(path)} carries its new key")
        assertTrue(restarted.db.renameIntents().isEmpty(), "nothing is owed any more")
    }

    @Test
    fun `a file rename stopped after its cloud move on a path-keyed drive rolls forward at the next start`() = runTest {
        val env = Env()
        env.seedTree()
        env.provider.stopAfterMove = true
        runCatching { env.hydration(this).rename("/R/D/x.bin", "/R/D/x.renamed") }
        env.provider.stopAfterMove = false

        val restarted = env.restart()
        restarted.hydration(this).replayPendingUploads()

        assertNull(restarted.db.getEntry("/R/D/x.bin"))
        assertEquals("id-/R/D/x.renamed", restarted.id("/R/D/x.renamed"))
    }

    // The new path's key proves nothing alone on a path-keyed drive: an item another device put there has it too.
    @Test
    fun `a rename stopped before its cloud move on a path-keyed drive is forgotten though another item holds the new name`() = runTest {
        val env = Env()
        env.seedTree()
        env.provider.moveFailure = kotlinx.coroutines.CancellationException("the daemon stopped before the cloud moved the item")
        runCatching { env.hydration(this).rename("/R/D/x.bin", "/R/D/x.renamed") }
        env.provider.moveFailure = null
        env.provider.seed("/R/D/x.renamed", "another device's bytes".toByteArray())

        val restarted = env.restart()
        restarted.hydration(this).replayPendingUploads()

        assertEquals("id-/R/D/x.bin", restarted.id("/R/D/x.bin"), "the file stays where it was")
        assertNull(restarted.db.getEntry("/R/D/x.renamed"), "the other item is not adopted as the moved one")
        assertTrue("/R/D/x.bin" in env.provider.items && "/R/D/x.renamed" in env.provider.items)
    }

    // #1599 review P2: the prefix move, the remote paths and the re-keying are one step; an interruption between them left the
    // rows at the new path with the old keys and, with no row at the old path, nothing to roll forward.
    @Test
    fun `a folder rename stopped between its prefix move and its re-keying leaves every row at the old path with its old key`() = runTest {
        val env = Env()
        env.seedTree()
        val rows = env.db.getEntryCount()
        env.failRekeyOf("id-/R/D/sub/y.bin")

        runCatching { env.hydration(this).rename("/R/D", "/R/E") }

        for (path in tree) assertEquals("id-$path", env.id(path), "$path keeps its row and its key")
        for (path in tree) assertNull(env.db.getEntry(renamed(path)), "${renamed(path)} has no row yet")
        assertEquals(rows, env.db.getEntryCount())
    }

    @Test
    fun `a folder rename stopped between its prefix move and its re-keying never leaves a row at the new path with an old key`() = runTest {
        val env = Env()
        env.seedTree()
        env.failRekeyOf("id-/R/D/sub/y.bin")

        runCatching { env.hydration(this).rename("/R/D", "/R/E") }

        for (path in tree) {
            val row = env.db.getEntry(renamed(path)) ?: continue
            assertEquals("id-${renamed(path)}", row.remoteId, "${renamed(path)} is at the new path only with its new key")
        }
    }

    @Test
    fun `a folder rename whose record survived its interruption re-keys every row at the next start`() = runTest {
        val env = Env()
        env.seedTree()
        env.failRekeyOf("id-/R/D/sub/y.bin")
        runCatching { env.hydration(this).rename("/R/D", "/R/E") }
        env.healRekey()
        env.db.recordRenameIntent(org.krost.unidrive.sync.model.RenameIntent("/R/D", "/R/E", "id-/R/D", false))

        val restarted = env.restart()
        restarted.hydration(this).replayPendingUploads()

        assertNull(restarted.db.getEntry("/R/D"))
        for (path in tree) assertEquals("id-${renamed(path)}", restarted.id(renamed(path)), "${renamed(path)} carries its new key")
        assertTrue(restarted.db.renameIntents().isEmpty(), "nothing is owed any more")
    }
}
