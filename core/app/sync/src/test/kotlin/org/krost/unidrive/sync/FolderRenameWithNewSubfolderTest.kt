package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.io.path.relativeTo
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1758: one delta renames a folder and brings new content in it. The move needs its target free, so it runs first. */
class FolderRenameWithNewSubfolderTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider
    private var delivery = 0

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("rename-subfolder")
        db = StateDatabase(TestScratch.directory("rename-subfolder-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private suspend fun pass(
        streaming: Boolean = false,
        skipTransfers: Boolean = false,
        skipRemoteGather: Boolean = false,
    ) = SyncEngine(
        provider = provider,
        db = db,
        syncRoot = root,
        conflictPolicy = ConflictPolicy.KEEP_BOTH,
        reporter = ProgressReporter.Silent,
        streamingReconciliation = streaming,
    ).syncOnce(skipTransfers = skipTransfers, skipRemoteGather = skipRemoteGather)

    private fun file(
        path: String,
        content: String,
        id: String = "id-$path",
    ): CloudItem {
        provider.files[path] = content.toByteArray()
        return CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z"), null, "hash-$content", null)
    }

    private fun folder(
        path: String,
        id: String = "id-$path",
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private fun gone(
        path: String,
        id: String = "id-$path",
        isFolder: Boolean = false,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, isFolder, null, null, null, null, deleted = true)

    private fun deliver(vararg pages: List<CloudItem>) {
        provider.deltaPages = pages.mapIndexed { i, page -> page to "cursor-$delivery-$i" }.also { delivery++ }
    }

    /** Syncs [before], then the delta [pages], then empty deltas until past the retry limit of a failed move. */
    private suspend fun follow(
        streaming: Boolean = false,
        before: List<CloudItem>,
        vararg pages: List<CloudItem>,
        beforeRename: () -> Unit = {},
        apply: Boolean = false,
    ) {
        deliver(before)
        pass(streaming)
        beforeRename()
        // The fake serves its pages once and then repeats the last one.
        provider = FakeCloudProvider().also { it.files.putAll(provider.files) }
        deliver(*pages)
        pass(streaming, skipTransfers = apply)
        if (apply) pass(streaming, skipRemoteGather = true)
        deliver(emptyList())
        repeat(11) { pass(streaming) }
    }

    private fun tree(): Map<String, String> =
        Files.walk(root).use { s ->
            s.filter { it != root && (it.isRegularFile() || Files.list(it).use { c -> c.count() == 0L }) }.toList()
                .associate { stamp(it.relativeTo(root).toString().replace('\\', '/')) to if (it.isRegularFile()) it.readText() else EMPTY }
        }.toSortedMap()

    private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local-T")

    private fun sent() = "up=${provider.uploadedPaths.map(::stamp)} del=${provider.deletedPaths} mv=${provider.movedPaths} mk=${provider.createdFolders}"

    private val o get() = listOf(folder("/o", "folder-1"), file("/o/x", "x1"))
    private val oIsN get() = listOf(folder("/n", "folder-1"), file("/n/x", "x1", "id-/o/x"))
    private val sub get() = listOf(folder("/n/sub"), file("/n/sub/z", "z1"))
    private val renamedWithSub = mapOf("n/sub/z" to "z1", "n/x" to "x1")

    private fun assertFollowed(expected: Map<String, String>) {
        assertEquals(expected, tree())
        assertEquals("up=[] del=[] mv=[] mk=[]", sent())
        assertEquals(emptyList(), db.pendingLocalMarks())
    }

    @Test
    fun `a folder rename with a new subfolder is followed when the children are delivered`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + sub))
            assertFollowed(renamedWithSub)
        }

    @Test
    fun `a folder rename with a new subfolder is followed when the folder is delivered alone`() =
        runTest {
            follow(before = o, pages = arrayOf(listOf(folder("/n", "folder-1")) + sub))
            assertFollowed(renamedWithSub)
        }

    @Test
    fun `a folder rename with a new subfolder is followed with streaming reconciliation`() =
        runTest {
            follow(streaming = true, before = o, pages = arrayOf(oIsN + sub))
            assertFollowed(renamedWithSub)
        }

    @Test
    fun `a new subfolder on a later page than the folder rename does not block the streamed move`() =
        runTest {
            follow(streaming = true, before = o, pages = arrayOf(oIsN, sub))
            assertFollowed(renamedWithSub)
        }

    @Test
    fun `a new file on a later page than the folder rename does not block the streamed move`() =
        runTest {
            follow(streaming = true, before = o, pages = arrayOf(oIsN, listOf(file("/n/new", "new"))))
            assertFollowed(mapOf("n/new" to "new", "n/x" to "x1"))
        }

    @Test
    fun `a new subfolder two levels down does not block the move`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + listOf(folder("/n/s"), folder("/n/s/t"), file("/n/s/t/z", "z1"))))
            assertFollowed(mapOf("n/s/t/z" to "z1", "n/x" to "x1"))
        }

    @Test
    fun `a folder moved into a new folder of the same delta arrives there`() =
        runTest {
            val moved = listOf(folder("/new"), folder("/new/o", "folder-1"), file("/new/o/x", "x1", "id-/o/x"), folder("/new/o/sub"), file("/new/o/sub/z", "z1"))
            follow(before = o, pages = arrayOf(moved))
            assertFollowed(mapOf("new/o/sub/z" to "z1", "new/o/x" to "x1"))
        }

    @Test
    fun `a renamed folder arrives in the new subfolder of another folder renamed in the same delta`() =
        runTest {
            val p = listOf(folder("/p", "folder-2"), file("/p/y", "y1"))
            val pInSub = listOf(folder("/n/sub/p", "folder-2"), file("/n/sub/p/y", "y1", "id-/p/y"), folder("/n/sub/p/q"), file("/n/sub/p/q/w", "w1"))
            follow(before = o + p, pages = arrayOf(oIsN + sub + pInSub))
            assertFollowed(renamedWithSub + mapOf("n/sub/p/q/w" to "w1", "n/sub/p/y" to "y1"))
        }

    @Test
    fun `a refresh moves the folder before it creates the subfolder and apply fetches the new file`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + sub), apply = true)
            assertFollowed(renamedWithSub)
        }

    @Test
    fun `a file the user added to the folder moves with it`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + sub), beforeRename = { Files.writeString(root.resolve("o/mine"), "mine") })
            assertEquals(renamedWithSub + mapOf("n/mine" to "mine"), tree())
        }

    @Test
    fun `guard - a folder rename onto a name deleted in the same delta is followed`() =
        runTest {
            val oldN = listOf(folder("/n", "old-n"), file("/n/gone", "g1"))
            follow(before = o + oldN, pages = arrayOf(listOf(gone("/n/gone"), gone("/n", "old-n", isFolder = true)) + oIsN + sub))
            assertEquals(renamedWithSub, tree().filterValues { it != EMPTY })
        }

    @Test
    fun `guard - a file of the user's at the new name is kept when the folder move runs first`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + sub), beforeRename = { Files.writeString(root.resolve("n"), "mine") })
            assertEquals(listOf("mine"), tree().values.filter { it == "mine" })
            assertEquals(renamedWithSub, tree().filterKeys { it in renamedWithSub })
        }

    @Test
    fun `a folder of the user's at the new name keeps its files and is merged with the renamed one`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + sub), beforeRename = {
                Files.createDirectory(root.resolve("n"))
                Files.writeString(root.resolve("n/mine"), "mine")
            })
            assertEquals(renamedWithSub + mapOf("n/mine" to "mine"), tree())
            assertEquals("up=[/n/mine] del=[] mv=[] mk=[]", sent())
        }

    @Test
    fun `guard - a folder rename with only a new file in it is followed`() =
        runTest {
            follow(before = o, pages = arrayOf(oIsN + listOf(file("/n/new", "new"))))
            assertFollowed(mapOf("n/new" to "new", "n/x" to "x1"))
        }

    private companion object {
        const val EMPTY = "<empty folder>"
    }
}
