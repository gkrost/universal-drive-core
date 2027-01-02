package org.krost.unidrive.engine

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.io.IOException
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
 * #1870: an item skipped by [RemoteGather.keepsPendingUpload] while a pending upload owns its path must not stay
 * invisible after a cursor-based delta moves past it.
 */
class RemoteEnumerationDeferredPendingTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val provider = CursorProvider()
    private val invalidated = mutableListOf<Set<String>>()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-deferred-pending")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        invalidated.clear()
    }

    @AfterTest
    fun tearDown() {
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun guard(scope: List<String> = emptyList()) =
        RemoteOperationGuard(
            standingScope = scope,
            syncPaths = emptyList(),
            excludePatterns = emptyList(),
            maxConcurrentTransfers = 2,
            matchesGlob = { _, _ -> false },
        )

    private fun gather(guard: RemoteOperationGuard = guard()) =
            RemoteGather(
                provider = provider,
                db = db,
                guard = guard,
                options = RemoteGather.Options(providerId = "test"),
                listener =
                    object : RemoteGather.Listener {
                        override fun onViewInvalidated(
                            changedPaths: Set<String>,
                            full: Boolean,
                            moved: List<RemoteGather.RemoteMerge.Move>,
                        ) {
                            invalidated += changedPaths
                        }
                    },
                log = LoggerFactory.getLogger(RemoteEnumerationDeferredPendingTest::class.java),
            )

    private fun enumeration(guard: RemoteOperationGuard = guard()) =
        RemoteEnumeration(
            gather = gather(guard),
            db = db,
            tracker = EnumerationTracker(),
            reapGuards = RemoteEnumeration.ReapGuards(cachePathOf = { tmp.resolve("cache").resolve(it.removePrefix("/")) }),
            log = LoggerFactory.getLogger(RemoteEnumerationDeferredPendingTest::class.java),
        )

    private fun remoteItem(
        id: String = "remote-1",
        path: String = "/new.txt",
        size: Long = 10L,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = size,
        isFolder = false,
        modified = Instant.parse("2026-01-01T00:00:00Z"),
        created = null,
        hash = "hash-$id",
        mimeType = null,
    )

    private fun pendingRow(path: String = "/new.txt") =
        SyncEntry(
            path = path,
            remoteId = null,
            remoteHash = null,
            remoteSize = 0L,
            remoteModified = null,
            localMtime = 1000L,
            localSize = 4L,
            isFolder = false,
            isPinned = false,
            isHydrated = true,
            lastSynced = Instant.now(),
            cacheBacked = true,
        )

    @Test
    fun `#1870 displaced item skipped behind pending upload is reread after pending row is gone`() =
        runTest {
            val enum = enumeration()
            db.upsertEntry(pendingRow("/new.txt"))
            val item = remoteItem()
            provider.remote["/new.txt"] = item
            provider.pages += DeltaPage(items = listOf(item), cursor = "c1", hasMore = false)

            enum.enumerate(reset = false)

            // Still pending after first poll: item must not overwrite the pending row.
            assertNull(assertNotNull(db.getEntry("/new.txt")).remoteId)
            assertTrue(assertNotNull(db.getEntry("/new.txt")).isPendingUpload)
            assertEquals(0, provider.metadataCalls.size)

            // Cursor advances; next delta is empty while row is still pending: no metadata read yet.
            provider.pages += DeltaPage(items = emptyList(), cursor = "c2", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(0, provider.metadataCalls.size)
            assertNull(assertNotNull(db.getEntry("/new.txt")).remoteId)

            // Pending row goes away (unlinked or dropped on restart). Next delta is still empty.
            db.deleteEntry("/new.txt")
            invalidated.clear()
            provider.pages += DeltaPage(items = emptyList(), cursor = "c3", hasMore = false)
            enum.enumerate(reset = false)

            assertEquals(listOf("/new.txt"), provider.metadataCalls)
            val listed = assertNotNull(db.getEntry("/new.txt"), "displaced item must become visible after pending row goes")
            assertEquals("remote-1", listed.remoteId)
            assertFalse(listed.isPendingUpload)
            assertTrue(invalidated.any { "/new.txt" in it })

            // Once merged, subsequent polls do not re-read it.
            provider.metadataCalls.clear()
            provider.pages += DeltaPage(items = emptyList(), cursor = "c4", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(0, provider.metadataCalls.size)
        }

    @Test
    fun `#1870 displaced item missing when reread clears the deferred path`() =
        runTest {
            val enum = enumeration()
            db.upsertEntry(pendingRow("/gone.txt"))
            val item = remoteItem(id = "remote-gone", path = "/gone.txt")
            provider.pages += DeltaPage(items = listOf(item), cursor = "c1", hasMore = false)
            enum.enumerate(reset = false)

            // Both the pending row and the remote item are now gone.
            db.deleteEntry("/gone.txt")
            provider.pages += DeltaPage(items = emptyList(), cursor = "c2", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(listOf("/gone.txt"), provider.metadataCalls)
            assertNull(db.getEntry("/gone.txt"))

            // Cleared: no further metadata calls.
            provider.metadataCalls.clear()
            provider.pages += DeltaPage(items = emptyList(), cursor = "c3", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(0, provider.metadataCalls.size)
        }

    @Test
    fun `#1870 transient metadata failure keeps the deferred path for the next poll`() =
        runTest {
            val enum = enumeration()
            db.upsertEntry(pendingRow("/flaky.txt"))
            val item = remoteItem(id = "remote-flaky", path = "/flaky.txt")
            provider.remote["/flaky.txt"] = item
            provider.pages += DeltaPage(items = listOf(item), cursor = "c1", hasMore = false)
            enum.enumerate(reset = false)

            db.deleteEntry("/flaky.txt")
            provider.failMetadata = true
            provider.pages += DeltaPage(items = emptyList(), cursor = "c2", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(listOf("/flaky.txt"), provider.metadataCalls)
            assertNull(db.getEntry("/flaky.txt"))

            provider.failMetadata = false
            provider.metadataCalls.clear()
            provider.pages += DeltaPage(items = emptyList(), cursor = "c3", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(listOf("/flaky.txt"), provider.metadataCalls)
            assertEquals("remote-flaky", assertNotNull(db.getEntry("/flaky.txt")).remoteId)
        }

    @Test
    fun `#1870 deferred path outside a narrowed scope is dropped without a metadata call`() =
        runTest {
            val guard = guard(listOf("/a"))
            val enum = enumeration(guard)
            db.upsertEntry(pendingRow("/a/new.txt"))
            provider.pages += DeltaPage(items = listOf(remoteItem(path = "/a/new.txt")), cursor = "c1", hasMore = false)
            enum.enumerate(reset = false)
            assertEquals(setOf("/a/new.txt"), gather(guard).savedDeferredPendingPaths())

            guard.swapTrackScope(listOf("/b"))
            db.deleteEntry("/a/new.txt")
            provider.failMetadata = true
            repeat(2) { poll ->
                provider.pages += DeltaPage(items = emptyList(), cursor = "c${poll + 2}", hasMore = false)
                enum.enumerate(reset = false)
                assertEquals(emptyList<String>(), provider.metadataCalls)
                assertEquals(emptySet<String>(), gather(guard).savedDeferredPendingPaths())
            }
        }

    @Test
    fun `#1870 saved deferred paths round-trip names with separators and escapes`() {
        val paths = linkedSetOf("/a\nb.txt", "/c\r\nd.txt", "/100% + x.txt", "/%0A.txt", "/ümlaut.txt")
        gather().saveDeferredPendingPaths(paths)
        assertEquals(paths, gather().savedDeferredPendingPaths())
    }

    @Test
    fun `#1870 a displaced item is reread under the spelling the provider gave it`() =
        runTest {
            val enum = enumeration()
            val nfc = "/caf\u00e9.txt"
            val nfd = "/cafe\u0301.txt"
            db.upsertEntry(pendingRow(nfc))
            val item = remoteItem(id = "remote-nfd", path = nfd)
            provider.remote[nfd] = item
            provider.pages += DeltaPage(items = listOf(item), cursor = "c1", hasMore = false)
            enum.enumerate(reset = false)
            assertNull(assertNotNull(db.getEntry(nfc)).remoteId)

            db.deleteEntry(nfc)
            provider.pages += DeltaPage(items = emptyList(), cursor = "c2", hasMore = false)
            enum.enumerate(reset = false)

            assertEquals(listOf(nfd), provider.metadataCalls)
            assertEquals("remote-nfd", assertNotNull(db.getEntry(nfc)).remoteId)
        }

    private class CursorProvider(
        base: CloudProvider = FakeViewProvider(),
    ) : CloudProvider by base {
        override val id: String = "test"
        override val deltaIsFullListing: Boolean = false
        val remote = mutableMapOf<String, CloudItem>()
        val pages = ArrayDeque<DeltaPage>()
        val metadataCalls = mutableListOf<String>()
        var failMetadata: Boolean = false

        override suspend fun getMetadata(path: String): CloudItem {
            metadataCalls += path
            if (failMetadata) throw IOException("transient failure")
            return remote[path] ?: throw RemoteItemNotFoundException("not found: $path")
        }

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage = pages.removeFirstOrNull() ?: DeltaPage(items = emptyList(), cursor = cursor ?: "c0", hasMore = false)
    }
}
