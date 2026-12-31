package org.krost.unidrive.engine

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

// The mount: one incremental delta changes a duplicate kept under its decorated name and deletes the item that has the name.
class RemoteEnumerationTwinDeleteTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val provider = Listing()

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-twin-delete")
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
    }

    @AfterTest
    fun tearDown() {
        db.close()
        tmp.toFile().deleteRecursively()
    }

    private fun cachePath(path: String): Path = tmp.resolve("cache").resolve(path.removePrefix("/"))

    private fun gather() =
        RemoteGather(
            provider = provider,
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
            listener =
                object : RemoteGather.Listener {
                    override fun onViewInvalidated(
                        changedPaths: Set<String>,
                        full: Boolean,
                        moved: List<RemoteGather.RemoteMerge.Move>,
                    ) = Unit
                },
            log = LoggerFactory.getLogger(RemoteEnumerationTwinDeleteTest::class.java),
        )

    private fun enumeration() =
        RemoteEnumeration(
            gather = gather(),
            db = db,
            tracker = EnumerationTracker(),
            reapGuards = RemoteEnumeration.ReapGuards(cachePathOf = ::cachePath),
            log = LoggerFactory.getLogger(RemoteEnumerationTwinDeleteTest::class.java),
        )

    private fun item(
        id: String,
        path: String,
        folder: Boolean = false,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = 1,
        isFolder = folder,
        modified = null,
        created = null,
        hash = null,
        mimeType = null,
    )

    private fun gone(
        id: String,
        path: String,
        folder: Boolean = false,
    ) = item(id, path, folder).copy(deleted = true)

    private fun cacheFile(path: String): Path {
        val p = cachePath(path)
        Files.createDirectories(p.parent)
        Files.writeString(p, "bytes")
        Files.setLastModifiedTime(p, FileTime.fromMillis(0))
        return p
    }

    private fun rows() = db.getAllEntries().associate { it.path to it.remoteId }

    private suspend fun started(vararg items: CloudItem): RemoteEnumeration {
        provider.fullListing = false
        provider.items = items.toList()
        return enumeration().also { assertTrue(it.enumerate(reset = false).ok) }
    }

    @Test
    fun `the deleted file is reaped with its cache copy, the duplicate gets its change and keeps its name and copy`() =
        runTest {
            for (tombstoneFirst in listOf(true, false)) {
                val enumeration = started(item(A, "/dup.txt"), item(B, "/dup.txt"), item("k", "/keep"))
                assertEquals(mapOf("/dup.txt" to A, TWIN to B, "/keep" to "k"), rows())
                val gone = cacheFile("/dup.txt")
                val kept = cacheFile(TWIN)

                provider.items = listOf(gone(A, "/dup.txt"), item(B, "/dup.txt").copy(size = 9)).let { if (tombstoneFirst) it else it.reversed() }
                val result = enumeration.enumerate(reset = false)

                assertEquals(1, result.reaped, "tombstone first: $tombstoneFirst")
                assertEquals(mapOf(TWIN to B, "/keep" to "k"), rows())
                assertEquals(9L, db.getEntry(TWIN)?.remoteSize)
                assertFalse(Files.exists(gone))
                assertTrue(Files.exists(kept))

                provider.items = emptyList()
                assertEquals(0, enumeration.enumerate(reset = false).reaped)
                assertEquals(mapOf(TWIN to B, "/keep" to "k"), rows())
                tearDown()
                setUp()
            }
        }

    @Test
    fun `a delete of the duplicate with a change of the file that has the name reaps the duplicate`() =
        runTest {
            val enumeration = started(item(A, "/dup.txt"), item(B, "/dup.txt"), item("k", "/keep"))

            provider.items = listOf(item(A, "/dup.txt").copy(size = 9), gone(B, "/dup.txt"))
            assertEquals(1, enumeration.enumerate(reset = false).reaped)

            assertEquals(mapOf("/dup.txt" to A, "/keep" to "k"), rows())
            assertEquals(9L, db.getEntry("/dup.txt")?.remoteSize)
        }

    @Test
    fun `a deleted folder takes the rows below it and none below the duplicate folder that changed`() =
        runTest {
            val x = item("x", "/d/x").copy(parentId = A)
            val y = item("y", "/d/x").copy(parentId = B)
            val enumeration = started(item(A, "/d", folder = true), item(B, "/d", folder = true), x, y, item("k", "/keep"))
            assertEquals(mapOf("/d" to A, "/d/x" to "x", "/d (dup-bbbbbbbb)" to B, "/d (dup-bbbbbbbb)/x" to "y", "/keep" to "k"), rows())

            provider.items = listOf(gone(A, "/d", folder = true), item(B, "/d", folder = true))
            enumeration.enumerate(reset = false)

            assertEquals(mapOf("/d (dup-bbbbbbbb)" to B, "/d (dup-bbbbbbbb)/x" to "y", "/keep" to "k"), rows())
        }

    /**
     * Only the tombstone of the item tracked at the key takes it back in [RemoteGather.placeTwins]: beside a changed kept
     * twin, the tombstone of another id that lost the same key stays out, so the key is absent from the changes and no
     * delete of that other item is delivered here.
     */
    @Test
    fun `placeTwins leaves the key free when a tombstone of another id loses it beside a changed kept twin`() = runTest {
        started(item(A, "/dup.txt"), item(B, "/dup.txt"), item("k", "/keep"))
        val gather = gather()
        gather.loadTwins()
        val changed = item(B, "/dup.txt").copy(size = 9)
        val changes = mutableMapOf("/dup.txt" to changed)
        val collisions =
            mutableMapOf(
                "/dup.txt" to RemoteGather.CollisionRecord(item(A, "/dup.txt")).also { it.tombstones.add(gone(C, "/dup.txt")) },
            )
        gather.placeTwins(changes, collisions, fullListing = false)
        assertEquals(changed, changes[TWIN], "$changes")
        assertFalse(changes.containsKey("/dup.txt"), "$changes")
    }

    private companion object {
        const val A = "aaaaaaaa-1"
        const val B = "bbbbbbbb-1"
        const val C = "cccccccc-1"
        const val TWIN = "/dup (dup-bbbbbbbb).txt"
    }

    private class Listing : CloudProvider {
        var items: List<CloudItem> = emptyList()
        var complete = true
        var fullListing = true
        private var listings = 0

        override val id = "test"
        override val displayName = "test"
        override var isAuthenticated = true
        override val allowsDuplicateNames = true

        override fun capabilities(): Set<Capability> = emptySet()

        override suspend fun authenticate() {}

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage {
            listings++
            return DeltaPage(items = items, cursor = "c$listings", hasMore = false, complete = complete)
        }

        override val deltaIsFullListing: Boolean get() = fullListing

        override suspend fun listChildren(path: String): List<CloudItem> = error("not used")

        override suspend fun getMetadata(path: String): CloudItem = error("not used")

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = error("not used")

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem = error("not used")

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) = error("not used")

        override suspend fun createFolder(path: String): CloudItem = error("not used")

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = error("not used")

        override suspend fun quota(): QuotaInfo = error("not used")
    }
}
