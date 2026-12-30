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

/** One delta deletes a folder and renames another one to its name. Red on main: the folder itself is not moved here. */
class FolderRenameOntoDeletedNameTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("onto-deleted")
        db = StateDatabase(TestScratch.directory("onto-deleted-db").resolve("state.db")).also { it.initialize() }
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

    private val o = listOf(folder("/o", "F"), file("/o/x", "x1", "X"))
    private val oldN = listOf(folder("/n", "OLD"), file("/n/g", "g333", "G"))
    private val oldNGone = oldN.reversed().map { it.copy(deleted = true) }
    private val renamed = listOf(folder("/n", "F"), file("/n/x", "x1", "X"))
    private val both = mapOf("/o/x" to "x1", "/n/g" to "g333")
    private val after = mapOf("/n/x" to "x1")
    private val local = setOf("n", "n/x")

    @Test
    fun `a rename onto a deleted name is followed when the folder is delivered alone`() =
        runTest { assertFollowed(both, o + oldN, after, oldNGone + folder("/n", "F"), local) }

    @Test
    fun `a rename onto the name of a deleted empty folder is followed when the folder is delivered alone`() =
        runTest { assertFollowed(mapOf("/o/x" to "x1"), o + folder("/n", "OLD"), after, listOf(oldNGone.last(), folder("/n", "F")), local) }

    @Test
    fun `a rename onto a deleted name leaves no old folder when the children are delivered`() =
        runTest { assertFollowed(both, o + oldN, after, oldNGone + renamed, local) }

    @Test
    fun `a rename onto a deleted name leaves no old folder with streaming reconciliation`() =
        runTest { assertFollowed(both, o + oldN, after, oldNGone + renamed, local, streaming = true) }

    @Test
    fun `guard - a rename onto a free name is followed`() =
        runTest { assertFollowed(mapOf("/o/x" to "x1"), o, after, renamed, local) }
}
