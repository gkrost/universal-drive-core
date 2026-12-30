package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.io.path.relativeTo
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * #1760: a file is deleted here and renamed in the cloud. A download-only pass used to bring the old name back beside an empty
 * file under the new one. The empty file had no row, so the next pass that may upload sent it as the user's own.
 */
class DownloadOnlyRenamedAwayTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private val planned = mutableListOf<String>()
    private var afterGather: () -> Unit = {}

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("download-only-rename")
        db = StateDatabase(TestScratch.directory("download-only-rename-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private suspend fun pass(
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        streaming: Boolean = false,
    ) {
        planned.clear()
        val reporter =
            object : ProgressReporter by ProgressReporter.Silent {
                override fun onActionCount(
                    total: Int,
                    preFilterTotal: Int,
                    filterReason: String?,
                ) = afterGather()

                override fun onActionProgress(
                    index: Int,
                    total: Int,
                    action: String,
                    path: String,
                ) {
                    planned += "$action $path"
                }
            }
        SyncEngine(
            provider = provider,
            db = db,
            syncRoot = root,
            conflictPolicy = ConflictPolicy.KEEP_BOTH,
            reporter = reporter,
            syncDirection = direction,
            streamingReconciliation = streaming,
        ).syncOnce()
    }

    private fun item(
        path: String,
        content: String,
        id: String,
        version: Long = 0,
    ) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version), null, "hash-$content", null)

    private fun deliver(
        cursor: String,
        vararg items: CloudItem,
    ) {
        provider.deltaItems = items.toList()
        provider.deltaCursor = cursor
    }

    private fun tree(): Map<String, String> =
        Files.walk(root).use { s ->
            s.filter { it.isRegularFile() }.toList().associate { it.relativeTo(root).toString().replace('\\', '/') to it.readText() }
        }.toSortedMap()

    private fun cloud() = provider.files.toSortedMap().mapValues { String(it.value) }

    /** `/a` and `/b` are synced; `/a` is then deleted here and is `/a2` in the cloud, with [content]. */
    private suspend fun deletedHereRenamedThere(
        content: String = "a1",
        version: Long = 0,
    ) {
        provider.files["/a"] = "a1".toByteArray()
        provider.files["/b"] = "b1".toByteArray()
        deliver("cursor-1", item("/a", "a1", "item-a"), item("/b", "b1", "item-b"))
        pass()
        Files.delete(root.resolve("a"))
        provider.files["/a2"] = content.toByteArray()
        provider.files["/a"] = content.toByteArray() // the fake finds content by path; a provider finds it by id under any name
        deliver("cursor-2", item("/a2", content, "item-a", version))
    }

    private suspend fun downloadOnly(streaming: Boolean = false) {
        pass(SyncDirection.DOWNLOAD, streaming)
        provider.files -= "/a"
        deliver("cursor-3")
    }

    private suspend fun assertSettles(
        content: String = "a1",
        streaming: Boolean = false,
    ) {
        repeat(3) { pass(streaming = streaming) }
        assertEquals(mapOf("/a2" to content, "/b" to "b1"), cloud(), "the cloud is as the other device left it")
        assertEquals(mapOf("a2" to content, "b" to "b1"), tree())
    }

    @Test
    fun `a download-only pass leaves no empty file that the next pass uploads`() =
        runTest {
            deletedHereRenamedThere()
            downloadOnly()
            assertSettles()
        }

    @Test
    fun `the same with streaming reconciliation`() =
        runTest {
            deletedHereRenamedThere()
            downloadOnly(streaming = true)
            assertSettles(streaming = true)
        }

    @Test
    fun `the same with a provider that refuses a create where a file is`() =
        runTest {
            provider.refuseUpload = { path, id, token -> id == null && token == null && path in provider.files }
            deletedHereRenamedThere()
            provider.metadataOverride["/a2"] = provider.deltaItems.single()
            downloadOnly()
            assertSettles()
        }

    @Test
    fun `the same when the file was edited in the cloud too`() =
        runTest {
            deletedHereRenamedThere("a2, edited", version = 60)
            downloadOnly()
            assertSettles("a2, edited")
        }

    @Test
    fun `guard - normal passes alone fetch the renamed file`() =
        runTest {
            deletedHereRenamedThere()
            pass()
            provider.files -= "/a"
            deliver("cursor-3")
            assertSettles()
        }

    @Test
    fun `guard - the empty file a failed download leaves keeps its row and is not uploaded`() =
        runTest {
            provider.files["/a2"] = "a1".toByteArray()
            provider.files["/b"] = "b1".toByteArray()
            deliver("cursor-1", item("/b", "b1", "item-b"))
            pass()
            deliver("cursor-2", item("/a2", "a1", "item-a"))
            provider.downloadFailCount = 1
            pass(SyncDirection.DOWNLOAD)
            assertEquals("", tree()["a2"])
            deliver("cursor-3")
            assertSettles()
        }

    @Test
    fun `one cloud item is planned at one local path`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deletedHereRenamedThere()
                pass(SyncDirection.DOWNLOAD, streaming)
                assertEquals(listOf("move /a -> /a2"), planned, "streaming=$streaming")
                assertEquals(listOf("/a2" to "item-a", "/b" to "item-b"), db.getAllEntries().map { it.path to it.remoteId }.sortedBy { it.first }, "streaming=$streaming")
            }
        }

    @Test
    fun `a new item at the old name is still downloaded beside the renamed one`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deletedHereRenamedThere()
                provider.files["/a"] = "another".toByteArray()
                deliver("cursor-2", item("/a2", "a1", "item-a"), item("/a", "another", "item-c", 60))
                repeat(2) {
                    pass(SyncDirection.DOWNLOAD, streaming)
                    deliver("cursor-3")
                }

                assertEquals(mapOf("a" to "another", "a2" to "a1", "b" to "b1"), tree(), "streaming=$streaming")
                assertEquals(emptyList(), provider.uploadedPaths.toList(), "streaming=$streaming")
            }
        }

    @Test
    fun `a new item at the old name is planned as its own download when the renamed file is still here`() =
        runTest {
            deletedHereRenamedThere()
            Files.writeString(root.resolve("a"), "a1")
            Files.setLastModifiedTime(root.resolve("a"), FileTime.from(Instant.parse("2026-03-28T12:00:00Z")))
            provider.files["/a"] = "another".toByteArray()
            deliver("cursor-2", item("/a2", "a1", "item-a"), item("/a", "another", "item-c", 60))
            pass(SyncDirection.DOWNLOAD)

            assertEquals(listOf("move /a -> /a2", "down /a"), planned)
            assertEquals(mapOf("a" to "another", "a2" to "a1", "b" to "b1"), tree())
        }

    @Test
    fun `download-only passes alone fetch the renamed file under its new name`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deletedHereRenamedThere()
                downloadOnly(streaming)
                pass(SyncDirection.DOWNLOAD, streaming)

                assertEquals(mapOf("a2" to "a1", "b" to "b1"), tree(), "streaming=$streaming")
            }
        }

    @Test
    fun `an empty file the user made is uploaded after a download-only pass`() =
        runTest {
            deletedHereRenamedThere()
            downloadOnly()
            Files.createFile(root.resolve("mine"))
            pass()

            assertEquals(listOf("/mine"), provider.uploadedPaths.toList())
        }

    @Test
    fun `a page that still names the old path is followed by the page with the new one`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deletedHereRenamedThere("a2, edited", version = 60)
                provider.deltaPages = listOf(listOf(item("/a", "a2, edited", "item-a", 60)) to "page-1", listOf(item("/a2", "a2, edited", "item-a", 60)) to "cursor-2")
                pass(SyncDirection.DOWNLOAD, streaming)
                provider.deltaPages = emptyList()
                provider.files -= "/a"
                deliver("cursor-3")
                assertSettles("a2, edited", streaming)
            }
        }

    @Test
    fun `a download at the old path that was streamed before the rename is known does no harm`() =
        runTest {
            for (landed in listOf(true, false)) {
                tearDown()
                setUp()
                deletedHereRenamedThere()
                val before = provider.downloadByIdCalls.size
                for (name in listOf("p2", "p3")) provider.files["/$name"] = name.toByteArray()
                provider.deltaPages =
                    listOf(
                        listOf(item("/a", "a1", "item-a")) to "page-1",
                        listOf(item("/p2", "p2", "item-p2")) to "page-2",
                        listOf(item("/p3", "p3", "item-p3")) to "page-3",
                        listOf(item("/a2", "a1", "item-a")) to "cursor-2",
                    )
                val started = CompletableDeferred<Unit>()
                val rest = CompletableDeferred<Unit>()
                provider.beforeDownload = { if (it == "/a") started.complete(Unit) }
                if (!landed) provider.downloadGates["/a"] = rest
                afterGather = { rest.complete(Unit) }
                var page = 0
                provider.suspendDuringDelta = {
                    if (++page == 4) {
                        started.await()
                        while (landed && !Files.exists(root.resolve("a"))) yield()
                    }
                }
                pass(SyncDirection.DOWNLOAD, streaming = true)
                if (landed) assertEquals("/a", provider.downloadByIdCalls[before].second, "the old path was fetched before the rename was known")
                provider.suspendDuringDelta = null
                provider.beforeDownload = null
                provider.deltaPages = emptyList()
                provider.files -= "/a"
                deliver("cursor-3")
                repeat(2) { pass(streaming = true) }

                assertEquals(emptyList(), provider.uploadedPaths + provider.deletedPaths + provider.movedPaths.map { "$it" }, "landed=$landed")
                assertEquals(mapOf("a2" to "a1", "b" to "b1", "p2" to "p2", "p3" to "p3"), tree(), "landed=$landed")
            }
        }

    @Test
    fun `guard - a file that was only deleted here is restored`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deletedHereRenamedThere()
                provider.files["/a"] = "a1".toByteArray()
                provider.files -= "/a2"
                deliver("cursor-2")
                pass(SyncDirection.DOWNLOAD, streaming)

                assertEquals(mapOf("a" to "a1", "b" to "b1"), tree(), "streaming=$streaming")
            }
        }
}
