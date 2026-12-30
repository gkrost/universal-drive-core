package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** One delta renames a folder and moves one of its children out of it. Red on main where the folder's move runs first. */
class ChildMovedOutOfRenamedFolderTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("moved-out")
        db = StateDatabase(TestScratch.directory("moved-out-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private fun file(
        path: String,
        content: String,
        id: String,
    ) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z"), null, "hash-$content", null)

    private fun folder(
        path: String,
        id: String,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private suspend fun pass(
        cursor: String,
        items: List<CloudItem>,
        streaming: Boolean,
    ) {
        provider.deltaItems = items
        provider.deltaCursor = cursor
        SyncEngine(
            provider = provider,
            db = db,
            syncRoot = root,
            conflictPolicy = ConflictPolicy.KEEP_BOTH,
            reporter = ProgressReporter.Silent,
            streamingReconciliation = streaming,
        ).syncOnce()
    }

    private fun hold(cloud: Map<String, String>) {
        provider.files.clear()
        cloud.forEach { (path, content) -> provider.files[path] = content.toByteArray() }
    }

    private fun tree(): Set<String> =
        Files.walk(root).use { w -> w.filter { it != root }.map { root.relativize(it).toString().replace('\\', '/') }.toList().toSortedSet() }

    /** One delta takes a synced cloud from [before] to [after]; two passes later both sides must hold [after], and nothing was sent. */
    private suspend fun assertFollowed(
        before: Map<String, String>,
        beforeItems: List<CloudItem>,
        after: Map<String, String>,
        delta: List<CloudItem>,
        local: Set<String>,
        streaming: Boolean = false,
    ) {
        hold(before)
        pass("cursor-1", beforeItems, streaming)
        hold(after)
        pass("cursor-2", delta, streaming)
        repeat(2) { pass("cursor-3", emptyList(), streaming) }
        val sent = "up=${provider.uploadedPaths} del=${provider.deletedPaths} mv=${provider.movedPaths} mk=${provider.createdFolders}"
        assertEquals("up=[] del=[] mv=[] mk=[]", sent)
        assertEquals(local.toSortedSet(), tree())
    }

    private val x = "/o/x" to "x1"
    private val w = "/o/c/w" to "w22"
    private val tracked = listOf(folder("/o", "F"), file("/o/x", "x1", "X"), folder("/o/c", "C"), file("/o/c/w", "w22", "W"))
    private val renamed = listOf(folder("/n", "F"), file("/n/x", "x1", "X"))

    private suspend fun assertMovedOut(
        to: String,
        delta: List<CloudItem>,
        streaming: Boolean = false,
    ) {
        val parents = generateSequence(to) { it.substringBeforeLast('/', "") }.takeWhile { it.isNotEmpty() }.map { it.drop(1) }
        val local = setOf("n", "n/x", "${to.drop(1)}/w") + parents
        assertFollowed(mapOf(x, w), tracked, mapOf("/n/x" to "x1", "$to/w" to "w22"), delta, local, streaming)
    }

    @Test
    fun `a subfolder moved into a new folder while its old parent is renamed is followed`() =
        runTest { assertMovedOut("/m/c", renamed + listOf(folder("/m", "M"), folder("/m/c", "C"), file("/m/c/w", "w22", "W"))) }

    @Test
    fun `a subfolder moved into a new folder is followed with streaming reconciliation`() =
        runTest { assertMovedOut("/m/c", renamed + listOf(folder("/m", "M"), folder("/m/c", "C"), file("/m/c/w", "w22", "W")), streaming = true) }

    @Test
    fun `a subfolder moved out is followed when the folders are delivered alone`() =
        runTest { assertMovedOut("/m/c", listOf(folder("/n", "F"), folder("/m", "M"), folder("/m/c", "C"))) }

    @Test
    fun `a subfolder moved to the top under a name that sorts after its old parent's new name is followed`() =
        runTest { assertMovedOut("/zz", renamed + listOf(folder("/zz", "C"), file("/zz/w", "w22", "W"))) }

    @Test
    fun `a file moved out of a renamed folder is followed`() =
        runTest {
            val delta = listOf(folder("/n", "F"), folder("/m", "M"), file("/m/x", "x1", "X"))
            assertFollowed(mapOf(x, w), tracked, mapOf("/m/x" to "x1", "/n/c/w" to "w22"), delta, setOf("m", "m/x", "n", "n/c", "n/c/w"))
        }

    @Test
    fun `guard - a subfolder moved to the top under a name that sorts first is followed`() =
        runTest { assertMovedOut("/c", renamed + listOf(folder("/c", "C"), file("/c/w", "w22", "W"))) }

    @Test
    fun `guard - a subfolder moved out of a folder that keeps its name is followed`() =
        runTest {
            val delta = listOf(folder("/m", "M"), folder("/m/c", "C"), file("/m/c/w", "w22", "W"))
            assertFollowed(mapOf(x, w), tracked, mapOf("/o/x" to "x1", "/m/c/w" to "w22"), delta, setOf("o", "o/x", "m", "m/c", "m/c/w"))
        }
}
