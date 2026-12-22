package org.krost.unidrive.engine

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1597, the rule on its own: a delivery that would move a row is held back only when the row, or a folder
 * above it, was changed by the engine itself at or after the listing began. Everything else moves as before.
 */
class LocalMovesTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private lateinit var moves: LocalMoves
    private val began = Instant.parse("2026-12-19T10:00:00Z")
    private val log = LoggerFactory.getLogger(LocalMovesTest::class.java)

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-1597-local-moves")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        moves = LocalMoves(db, log)
    }

    @AfterTest
    fun tearDown() {
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun row(
        path: String,
        id: String,
        folder: Boolean = false,
        by: String? = null,
        at: Instant? = null,
    ) = SyncEntry(
        path = path,
        remoteId = id,
        remoteHash = if (folder) null else "h-$id",
        remoteSize = if (folder) 0 else 5,
        remoteModified = null,
        localMtime = null,
        localSize = null,
        isFolder = folder,
        isPinned = false,
        isHydrated = false,
        lastSynced = Instant.parse("2026-12-01T00:00:00Z"),
        changedBy = by,
        changedAtMs = at?.toEpochMilli(),
    ).also { db.upsertEntry(it) }

    @Test
    fun `before any listing began nothing is held back`() {
        val moved = row("/new", "f", folder = true, by = "local", at = began)

        assertFalse(LocalMoves(db, log).keepsBack(moved, "/old"))
    }

    @Test
    fun `a row the engine moved at or after the listing began is held back, the same millisecond included`() {
        moves.listingBegan(began)
        val moved = row("/new", "f", folder = true, by = "local", at = began)

        assertTrue(moves.keepsBack(moved, "/old"))
        assertTrue(moves.keptBack("/old"))
    }

    @Test
    fun `a row below a folder the engine moved after the listing began is held back`() {
        moves.listingBegan(began)
        row("/new", "f", folder = true, by = "local", at = began.plusSeconds(1))
        val child = row("/new/sub/a.txt", "a")
        row("/new/sub", "s", folder = true)

        assertTrue(moves.keepsBack(child, "/old/sub/a.txt"))
    }

    @Test
    fun `a row the engine changed before the listing began moves`() {
        moves.listingBegan(began)
        val moved = row("/new", "f", folder = true, by = "local", at = began.minusMillis(1))

        assertFalse(moves.keepsBack(moved, "/old"))
        assertFalse(moves.keptBack("/old"))
    }

    @Test
    fun `a row the cloud changed after the listing began moves`() {
        moves.listingBegan(began)
        val moved = row("/new", "f", folder = true, by = "remote", at = began.plusSeconds(1))

        assertFalse(moves.keepsBack(moved, "/old"))
    }

    @Test
    fun `a row with no record of its last change moves`() {
        moves.listingBegan(began)
        val moved = row("/new", "f", folder = true, by = "local", at = null)

        assertFalse(moves.keepsBack(moved, "/old"))
        assertFalse(moves.keepsBack(row("/other", "o"), "/elsewhere"))
    }

    @Test
    fun `a new listing forgets what the last one held back`() {
        moves.listingBegan(began)
        assertTrue(moves.keepsBack(row("/new", "f", folder = true, by = "local", at = began), "/old"))

        moves.listingBegan(began.plusSeconds(60))

        assertFalse(moves.keptBack("/old"))
    }

    // gkrost/universal-drive-core#1599: a path-keyed move gives the row a new key; a listing older than the move still names the old.
    @Test
    fun `a key a move retired since the listing began names the row that holds its successor, through a second move`() {
        moves.listingBegan(began)
        row("/c", "/c", folder = true, by = "local", at = Instant.now())
        moves.rekeyed("/a", "/b")
        moves.rekeyed("/b", "/c")

        assertEquals(setOf("/a", "/c"), moves.withRekeyed(mutableSetOf("/a")))
        assertTrue(moves.keepsBackRetired("/a", "/a"))
    }

    @Test
    fun `a round trip a to b to a still names the live a for a listing that saw b`() {
        moves.listingBegan(began)
        row("/a", "/a", folder = true, by = "local", at = Instant.now())
        moves.rekeyed("/a", "/b")
        moves.rekeyed("/b", "/a")

        assertEquals(setOf("/b", "/a"), moves.withRekeyed(mutableSetOf("/b")))
        assertTrue(moves.keepsBackRetired("/b", "/b"))
    }

    @Test
    fun `a round trip names nothing new for a listing that saw a before both moves`() {
        moves.listingBegan(began)
        moves.rekeyed("/a", "/b")
        moves.rekeyed("/b", "/a")

        assertEquals(setOf("/a"), moves.withRekeyed(mutableSetOf("/a")))
    }

    @Test
    fun `a second item reusing a retired key keeps the first item's successor`() {
        moves.listingBegan(began)
        moves.rekeyed("/a", "/b")
        moves.rekeyed("/c", "/a")
        moves.rekeyed("/a", "/d")

        assertEquals(setOf("/a", "/b", "/d"), moves.withRekeyed(mutableSetOf("/a")))
        assertEquals(setOf("/c", "/d"), moves.withRekeyed(mutableSetOf("/c")))
    }

    @Test
    fun `a key retired before the listing began names nothing, and the next listing forgets it`() {
        moves.rekeyed("/a", "/b")
        row("/b", "/b", folder = true, by = "local", at = Instant.now())
        moves.listingBegan(Instant.now().plusSeconds(60))

        assertEquals(setOf("/a"), moves.withRekeyed(mutableSetOf("/a")))
        assertFalse(moves.keepsBackRetired("/a", "/a"))
        moves.listingBegan(Instant.now().plusSeconds(120))
        moves.listingBegan(Instant.now().minusSeconds(3600))
        assertFalse(moves.keepsBackRetired("/a", "/a"), "pruned once a second listing began after the move")
    }

    // The mirror's merge (no keepPendingUploads) plans its own moves from the listing: the rule is the mount's only.
    @Test
    fun `the mirror's merge still moves a row the engine changed after the listing began`() {
        val gather =
            RemoteGather(
                provider = FakeViewProvider(kinds = emptySet()),
                db = db,
                guard =
                    RemoteOperationGuard(
                        standingScope = emptyList(),
                        syncPaths = emptyList(),
                        excludePatterns = emptyList(),
                        maxConcurrentTransfers = 2,
                        matchesGlob = { _, _ -> false },
                    ),
                options = RemoteGather.Options(providerId = "test"),
                listener = object : RemoteGather.Listener {},
                log = log,
            )
        gather.localMoves.listingBegan(began)
        row("/b.txt", "1", by = "local", at = began.plusSeconds(1))
        val delivered = CloudItem(id = "1", name = "a.txt", path = "/a.txt", size = 5, isFolder = false, modified = null, created = null, hash = "h-1", mimeType = null)

        gather.updateRemoteEntries(mapOf("/a.txt" to delivered))

        assertEquals("1", assertNotNull(db.getEntry("/a.txt")).remoteId)
        assertNull(db.getEntry("/b.txt"))
    }
}
