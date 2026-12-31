package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** UD-360: what a gather that did not deliver an item proves about it. */
class ProvenGoneTest {
    private val db = StateDatabase(TestScratch.directory("proven-gone").resolve("state.db"), inMemory = true).also { it.initialize() }
    private val gather =
        RemoteGather(
            provider = FakeViewProvider(kinds = emptySet()),
            db = db,
            guard = RemoteOperationGuard(emptyList(), emptyList(), emptyList(), maxConcurrentTransfers = 2, matchesGlob = { _, _ -> false }),
            options = RemoteGather.Options(providerId = "test"),
            listener = object : RemoteGather.Listener {},
            log = LoggerFactory.getLogger(ProvenGoneTest::class.java),
        )
    private val folder = row("/d", "D", folder = true)
    private val file = row("/d/s/x", "X")

    @AfterTest
    fun tearDown() = db.close()

    private fun row(
        path: String,
        id: String,
        folder: Boolean = false,
        synced: Instant = Instant.parse("2026-03-01T00:00:00Z"),
    ) = SyncEntry(
        path = path, remoteId = id, remoteHash = null, remoteSize = 5, remoteModified = null, localMtime = null, localSize = null,
        isFolder = folder, isPinned = false, isHydrated = false, lastSynced = synced,
    )

    private fun item(
        path: String,
        id: String,
        deleted: Boolean = false,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 5, false, null, null, null, null, deleted = deleted)

    private fun isGone(
        complete: Boolean,
        row: SyncEntry = file,
        items: List<CloudItem> = emptyList(),
        unreachable: Set<String> = emptySet(),
        twins: Set<String> = emptySet(),
    ): Boolean {
        db.upsertEntry(folder)
        db.upsertEntry(row("/d/s", "S", folder = true))
        db.upsertEntry(row)
        val listing = GatheredUnreachable()
        listing.add(DeltaPage(items, "c", hasMore = false, unreachableIds = unreachable))
        listing.twins = twins
        gather.recordUnreachable(listing, fullListing = false)
        return gather.provenGone(db, listOf(row), items.associateBy { it.path }, complete) == setOf(row.remoteId)
    }

    @Test
    fun `silence proves something only in a complete listing`() = assertEquals(true to false, isGone(complete = true) to isGone(complete = false))

    @Test
    fun `a tombstone of the item, of its path or of a folder it was in is proof in any listing`() {
        for (tombstone in listOf(item("/d/s/x", "X", deleted = true), item("/d/s/x", "", deleted = true), item("/d", "D", deleted = true), item("/d", "", deleted = true))) {
            assertEquals(true to true, isGone(true, items = listOf(tombstone)) to isGone(false, items = listOf(tombstone)), "$tombstone")
        }
        assertEquals(false, isGone(false, items = listOf(item("/d/s/x", "OTHER", deleted = true))), "a tombstone of another item at the same path")
    }

    @Test
    fun `a delete is lost only when a live item has its path`() {
        val tombstone = item("/d/s/x", "X", deleted = true)
        for ((atItsPath, lost) in listOf(tombstone to emptySet(), item("/d/s/x", "NEW") to setOf("X"))) {
            isGone(false, items = listOf(tombstone))
            assertEquals(lost, gather.deletedUnderTakenPath(listOf(file), mapOf("/d/s/x" to atItsPath)))
        }
        assertEquals(emptySet(), gather.deletedUnderTakenPath(listOf(file), emptyMap()))
        assertEquals(emptySet(), gather.deletedUnderTakenPath(listOf(file), mapOf("/d/s/x" to item("/d/s/x", "NEW"), "/z" to item("/z", "X"))), "it is back")
    }

    @Test
    fun `an item or folder that was deleted and is back is there`() {
        assertEquals(false, isGone(true, items = listOf(item("/d/s/x", "X", deleted = true), item("/z", "X"))))
        assertEquals(false, isGone(false, items = listOf(item("/d", "D", deleted = true), item("/z", "D"))))
    }

    @Test
    fun `the tombstone of a folder says nothing about what a folder moved out of it took along`() =
        assertEquals(false, isGone(false, items = listOf(item("/d", "D", deleted = true), item("/z", "S"))))

    @Test
    fun `an item the listing names without a place is there`() {
        assertEquals(false, isGone(true, unreachable = setOf("X")))
        assertEquals(false, isGone(true, items = listOf(item("/d", "D", deleted = true)), unreachable = setOf("X")))
        assertEquals(false, isGone(true, twins = setOf("X")))
    }

    @Test
    fun `an item refused for its name is there`() {
        gather.resolveItemPath(item("/d/../x", "X"))
        assertEquals(false, isGone(true))
    }

    @Test
    fun `a file written while the listing ran, or sent just before it, is there`() {
        assertEquals(false, isGone(true, row = row("/d/s/x", "X", synced = Instant.now().plusSeconds(5))))
        gather.markRecentlyUploaded("/d/s/x")
        assertEquals(false, isGone(true))
        gather.recentlyUploaded["/d/s/x"] = Instant.now().minus(RemoteGather.RECENT_UPLOAD_REAP_GRACE).minusSeconds(5)
        assertEquals(true, isGone(true), "sent long ago")
    }

    @Test
    fun `a delta says nothing about what is in a folder it names, a full listing does`() {
        val moved = item("/z", "D")
        assertEquals(false, isGone(true, items = listOf(moved)), "it went along")
        assertEquals(true, isGone(true, items = listOf(moved, item("/z/s/x", "OTHER"))), "another item has its place")
        assertEquals(true, isGone(true, items = listOf(moved, item("/z/s", "OTHER"))), "another item has the place of the folder it was in")
        gather.cursorState.setLastGatherFull(true)
        assertEquals(true, isGone(true, items = listOf(moved)), "a full listing would show it")
    }

    @Test
    fun `an item is there when it is named otherwise beside its tombstone`() {
        val tombstone = item("/d/s/x", "X", deleted = true)
        assertEquals(false, isGone(true, items = listOf(tombstone), unreachable = setOf("X")))
        assertEquals(false, isGone(true, items = listOf(tombstone), twins = setOf("X")))
        gather.resolveItemPath(item("/d/../x", "X"))
        assertEquals(false, isGone(true, items = listOf(tombstone)))
    }

    @Test
    fun `an item refused for its name and deleted later is gone, also when its tombstone has no path`() {
        gather.resolveItemPath(item("/d/../x", "X"))
        gather.resolveItemPath(item("", "X", deleted = true))
        assertEquals(true, isGone(false, items = listOf(item("", "X", deleted = true))))
    }

    @Test
    fun `an unreachable folder keeps what is in it when the folder around it is deleted`() =
        assertEquals(false, isGone(true, items = listOf(item("/d", "D", deleted = true)), unreachable = setOf("S")))

    @Test
    fun `a folder is there as long as something in it is not proven gone`() {
        val inner = row("/d/s", "S", folder = true)
        listOf(folder, inner, file).forEach(db::upsertEntry)

        fun goneOf(
            unreachable: Set<String>,
            vararg items: CloudItem,
        ): Set<String> {
            gather.recordUnreachable(GatheredUnreachable().also { it.add(DeltaPage(items.toList(), "c", hasMore = false, unreachableIds = unreachable)) }, fullListing = false)
            return gather.provenGone(db, listOf(folder, inner, file), items.associateBy { it.path }, complete = true)
        }
        assertEquals(setOf("D", "S", "X"), goneOf(emptySet()))
        assertEquals(emptySet(), goneOf(setOf("X")))
        assertEquals(setOf("D"), goneOf(setOf("X"), item("/z", "S")), "the file went out of it with its folder")
    }
}
