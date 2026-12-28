package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.RemoteConflictException
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

/**
 * gkrost/universal-drive-core#1623, the mirror's half: a local rename is applied in the cloud as a move that names the version the
 * row records. Another device overwrote the source: the move is refused, and the next pass keeps both files.
 */
class RemoteMoveOverwrittenSourceTest {
    private val syncRoot = TestScratch.directory("ud-1623-mirror")
    private val db = StateDatabase(TestScratch.directory("ud-1623-mirror-db").resolve("state.db")).also { it.initialize() }
    private val provider = FakeCloudProvider()

    private fun engine() = SyncEngine(provider = provider, db = db, syncRoot = syncRoot)

    private fun list(
        content: String,
        version: String,
    ) {
        provider.files["/a.txt"] = content.toByteArray()
        provider.deltaItems =
            listOf(
                CloudItem(
                    id = "id-/a.txt",
                    name = "a.txt",
                    path = "/a.txt",
                    size = content.length.toLong(),
                    isFolder = false,
                    modified = Instant.parse("2026-12-20T10:00:00Z"),
                    created = null,
                    hash = null,
                    mimeType = null,
                    version = version,
                ),
            )
        provider.deltaCursor = "cursor-$version"
    }

    private suspend fun renamedLocally() {
        list("ours", "etag-ours")
        engine().syncOnce()
        assertEquals("ours", Files.readString(syncRoot.resolve("a.txt")), "precondition: the file is mirrored")
        Files.move(syncRoot.resolve("a.txt"), syncRoot.resolve("b.txt"))
        provider.deltaItems = emptyList()
        provider.deltaCursor = "cursor-2"
    }

    @Test
    fun `a local rename moves the cloud file under the row's version`() =
        runTest {
            renamedLocally()

            engine().syncOnce()

            assertEquals(listOf<String?>("etag-ours"), provider.moveIfMatch)
            assertEquals(listOf("/a.txt" to "/b.txt"), provider.movedPaths)
        }

    @Test
    fun `a refused move leaves the row, and the next pass has both files`() =
        runTest {
            renamedLocally()
            provider.moveThrowByPath["/a.txt"] = RemoteConflictException("the source moved on")

            engine().syncOnce()

            assertEquals("etag-ours", assertNotNull(db.getEntry("/a.txt")).remoteVersion, "the row still records the version it had")
            assertEquals("ours", Files.readString(syncRoot.resolve("b.txt")))

            list("the other device's", "etag-theirs")
            engine().syncOnce()

            assertEquals("the other device's", Files.readString(syncRoot.resolve("a.txt")))
            assertEquals("ours", Files.readString(syncRoot.resolve("b.txt")))
            assertEquals("ours", provider.files.getValue("/b.txt").decodeToString())
        }
}
