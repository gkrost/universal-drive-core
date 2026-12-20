package org.krost.unidrive.hydration

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.EntryStatus
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * gkrost/universal-drive-core#1587: `rm -rf` right after a rename through the mount was refused `not_empty
 * reason=remote_unobserved`, the child being the renamed file. The provider here keys its items by their path, as S3 does:
 * a move is a copy to the new key, so the moved item comes back with a new id, and a delete by id goes by the key the id
 * names. The renamed row kept the old key, so the unlink `rm` sent deleted that key (gone already, a success) and left the
 * object at the new key standing; the folder delete's listing then named it as a child no row holds.
 */
class HydrationRmdirAfterRenameTest {
    private class Env {
        val provider = MemProvider().apply { deleteByKeyId = true }
        val db = StateDatabase(dbPath = TestScratch.directory("ud-1587-db").resolve("state.db"), inMemory = true)
        val engine: MountHost
        val mount: MountEngine

        init {
            db.initialize()
            engine =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = TestScratch.directory("ud-1587-sync"),
                    cacheRoot = TestScratch.directory("ud-1587-cache"),
                )
            mount = MountEngine.over(engine)
        }
    }

    @Test
    fun `a file renamed through the mount takes the moved item's id`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.provider.seed("/R/x.bin", "x bytes".toByteArray())
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/x.bin.renamed"))

        assertEquals("id-/R/x.bin.renamed", assertNotNull(env.db.getEntry("/R/x.bin.renamed")).remoteId)
    }

    @Test
    fun `rm -rf right after a rename through the mount removes the tree`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.provider.seed("/R/x.bin", "x bytes".toByteArray())
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(true, assertIs<ListResult.Ok>(hydration.list("/R")).complete, "precondition: the folder was listed whole")

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/x.bin.renamed"))
        // rm -rf: readdir, unlink every entry, then a plain rmdir of the folder.
        assertEquals(
            listOf("x.bin.renamed"),
            assertIs<ListResult.Ok>(hydration.list("/R")).entries.map { it.path.substringAfterLast('/') },
        )
        assertEquals(UnlinkResult.Ok, hydration.unlink("/R/x.bin.renamed"))
        testScheduler.advanceUntilIdle()

        assertEquals(RmdirResult.Ok, hydration.rmdir("/R", recursive = false))
        assertFalse("/R/x.bin.renamed" in env.provider.items, "the unlink deleted the object at the new key")
    }

    @Test
    fun `a file renamed on a path-keyed drive keeps the marks its row carried`() = runTest {
        val env = Env()
        env.provider.seedFolder("/R")
        env.provider.seed("/R/x.bin", "x bytes".toByteArray())
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        val refusal = "1700000000000|7|1700000060000|quota"
        assertTrue(env.db.markUploadRefused("/R/x.bin", refusal, keepCloudBaseline = true))
        assertTrue(env.db.markNameBlocked("/R/x.bin", "name_collides", "X.BIN"))
        assertTrue(env.db.setPendingLocal("/R/x.bin", PendingLocal.DELETE))

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/x.bin.renamed"))

        assertEquals("id-/R/x.bin.renamed", assertNotNull(env.db.getEntry("/R/x.bin.renamed")).remoteId)
        assertEquals(refusal, env.db.uploadRefusal("/R/x.bin.renamed"), "the upload refusal moved with the row")
        assertEquals(StateDatabase.NameBlock("name_collides", "X.BIN"), env.db.nameBlock("/R/x.bin.renamed"))
        assertEquals(PendingLocal.DELETE, env.db.pendingLocalMarkAt("/R/x.bin.renamed"), "the pending remote change moved with the row")
    }

    // The move's answer is followed against the destination row as it is when the row is written, not as an earlier read saw it.
    @Test
    fun `a destination row that took another id keeps it and its own record`() {
        val env = Env()
        val before = fileRow("/R/x.bin", "id-/R/x.bin", hash = "old")
        val polled = fileRow("/R/x.bin.renamed", "id-/R/x.bin.renamed", hash = "polled")
        env.db.upsertEntry(polled)

        MoveRecord.follow(env.db, before, "/R/x.bin.renamed", movedItem("/R/x.bin.renamed", hash = "moved"), heldBefore = null)

        val row = assertNotNull(env.db.getEntry("/R/x.bin.renamed"))
        assertEquals("id-/R/x.bin.renamed", row.remoteId)
        assertEquals("polled", row.remoteHash, "the row the poll wrote is not replaced by the move's answer")
    }

    @Test
    fun `a rekeyed row keeps the local state it has now`() {
        val env = Env()
        val before = fileRow("/R/x.bin", "id-/R/x.bin", hash = "old")
        env.db.upsertEntry(before.copy(path = "/R/x.bin.renamed", isHydrated = true, localMtime = 42L, localSize = 7L))

        MoveRecord.follow(env.db, before, "/R/x.bin.renamed", movedItem("/R/x.bin.renamed", hash = "moved"), heldBefore = null)

        val row = assertNotNull(env.db.getEntry("/R/x.bin.renamed"))
        assertEquals("id-/R/x.bin.renamed", row.remoteId)
        assertEquals(Triple(true, 42L, 7L), Triple(row.isHydrated, row.localMtime, row.localSize))
        assertEquals(1, env.db.getEntryCount(), "one alive row: the old id's row became the new id's")
    }

    @Test
    fun `a rekey replaces a tombstone that holds the new id`() {
        val env = Env()
        env.db.upsertEntry(fileRow("/R/x.bin.renamed", "id-/R/x.bin.renamed", hash = "earlier").copy(status = EntryStatus.DELETED))
        val before = fileRow("/R/x.bin", "id-/R/x.bin", hash = "old")
        env.db.upsertEntry(before.copy(path = "/R/x.bin.renamed"))

        MoveRecord.follow(env.db, before, "/R/x.bin.renamed", movedItem("/R/x.bin.renamed", hash = "moved"), heldBefore = null)

        val row = assertNotNull(env.db.getEntry("/R/x.bin.renamed"))
        assertEquals("id-/R/x.bin.renamed", row.remoteId)
        assertEquals("old", row.remoteHash, "the moved row, not the tombstone, holds the id")
        assertEquals(0L, env.db.deadEntryCount(), "the tombstone is gone")
    }

    // An alive row elsewhere that holds the new id is not taken over: the moved row keeps its id for the next poll to settle.
    @Test
    fun `a rekey leaves an alive row elsewhere that holds the new id`() {
        val env = Env()
        val other = fileRow("/S/aliased.bin", "id-/R/x.bin.renamed", hash = "other")
        env.db.upsertEntry(other)
        val before = fileRow("/R/x.bin", "id-/R/x.bin", hash = "old")
        env.db.upsertEntry(before.copy(path = "/R/x.bin.renamed"))

        MoveRecord.follow(env.db, before, "/R/x.bin.renamed", movedItem("/R/x.bin.renamed", hash = "moved"), heldBefore = null)

        assertEquals("id-/R/x.bin", assertNotNull(env.db.getEntry("/R/x.bin.renamed")).remoteId)
        assertEquals("other", assertNotNull(env.db.getEntry("/S/aliased.bin")).remoteHash)
        assertEquals(2, env.db.getEntryCount())
    }

    // gkrost/universal-drive-core#1590 follow-up: S3 lists an object with no content hash and its ETag as the version; a copy to the
    // new key can get an ETag of its own (a multipart source copied as one part) and a new time, and the HEAD after it can name an
    // MD5. The rekeyed row keeps its recorded hash; the next poll must still find the hydrated copy current, with no download.
    @Test
    fun `a hydrated multipart file renamed on an S3-like drive whose copy answers another ETag is unchanged at the next poll`() = runTest {
        assertUnchangedAfterS3LikeRename(recordedHash = null, sourceETag = "etag-mp-2")
    }

    @Test
    fun `a hydrated file with a recorded MD5 renamed on an S3-like drive whose copy answers another ETag is unchanged at the next poll`() =
        runTest {
            assertUnchangedAfterS3LikeRename(recordedHash = "etag-sp", sourceETag = "etag-sp")
        }

    private suspend fun kotlinx.coroutines.test.TestScope.assertUnchangedAfterS3LikeRename(
        recordedHash: String?,
        sourceETag: String,
    ) {
        val env = Env()
        env.provider.seedFolder("/R")
        env.provider.seed("/R/x.bin", "x bytes".toByteArray())
        env.provider.items["/R/x.bin"] = env.provider.items.getValue("/R/x.bin").copy(hash = recordedHash, version = sourceETag)
        env.mount.enumerateRemoteIntoState(reset = false)
        val hydration = HydrationImpl(env.engine, env.db, recoveryUploadScope = this)
        assertEquals(HydrateResult.Ok, hydration.hydrate("/R/x.bin"))
        assertEquals(recordedHash, assertNotNull(env.db.getEntry("/R/x.bin")).remoteHash, "precondition: the recorded hash")
        val downloads = env.provider.downloads.size
        env.provider.moveLanded = { moved ->
            val listed = moved.copy(hash = null, version = "etag-copy", modified = Instant.parse("2026-12-20T10:00:00Z"))
            listed to listed.copy(hash = "etag-copy")
        }

        assertEquals(RenameResult.Ok, hydration.rename("/R/x.bin", "/R/x.bin.renamed"))
        env.mount.enumerateRemoteIntoState(reset = false)

        val row = assertNotNull(env.db.getEntry("/R/x.bin.renamed"))
        assertEquals("id-/R/x.bin.renamed", row.remoteId)
        assertTrue(row.isHydrated, "the poll kept the hydrated copy: $row")
        assertEquals("etag-copy", row.remoteVersion)
        assertEquals(HydrateResult.Ok, hydration.hydrate("/R/x.bin.renamed"))
        assertEquals(downloads, env.provider.downloads.size, "the cache copy is current: nothing was downloaded again")
    }

    private fun fileRow(
        path: String,
        id: String,
        hash: String,
    ) = SyncEntry(
        path = path,
        remoteId = id,
        remoteHash = hash,
        remoteSize = 7,
        remoteModified = Instant.parse("2026-12-18T13:37:00Z"),
        localMtime = null,
        localSize = null,
        isFolder = false,
        isPinned = false,
        isHydrated = false,
        lastSynced = Instant.parse("2026-12-18T13:37:00Z"),
    )

    private fun movedItem(
        path: String,
        hash: String,
    ) = CloudItem(
        id = "id-$path",
        name = path.substringAfterLast('/'),
        path = path,
        size = 7,
        isFolder = false,
        modified = Instant.parse("2026-12-18T13:37:25Z"),
        created = null,
        hash = hash,
        mimeType = null,
    )
}
