package org.krost.unidrive.sync

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * #1768: a new cloud item takes the name a tracked one still has here. Streamed to that name, its content went along with
 * the old item's local move. The buffered gather, which transfers nothing before the moves, says what the pass has to end in.
 */
class StreamedOldNameTakenTest {
    /** After a pass: the files here, the rows of files ("id" or "id, no content"), and what the pass sent. */
    private data class State(val local: Map<String, String>, val rows: Map<String, String>, val sent: List<String>)

    private inner class Mirror(private val streaming: Boolean, private val direction: SyncDirection) : AutoCloseable {
        val root: Path = TestScratch.directory("old-name-taken")
        val db = StateDatabase(TestScratch.directory("old-name-taken-db").resolve("state.db")).also { it.initialize() }
        val cloud = mutableMapOf<String, ByteArray>()
        private val contentOf = mutableMapOf<String, String>()
        private var passes = 0

        suspend fun pass(
            pages: List<List<CloudItem>>,
            direction: SyncDirection = this.direction,
            beforePage: suspend (FakeCloudProvider, Int) -> Unit = { _, _ -> },
        ): State {
            pages.flatten().filter { !it.deleted && !it.isFolder }.forEach {
                contentOf[it.id] = it.hash!!.removePrefix("hash-")
                cloud[it.path] = contentOf.getValue(it.id).toByteArray()
            }
            val provider = FakeCloudProvider()
            provider.files.putAll(cloud)
            provider.deltaPages = pages.mapIndexed { i, page -> page to "cursor-$passes-$i" }.also { passes++ }
            provider.suspendDuringDelta = { if (streaming) beforePage(provider, provider.deltaCalls) }
            // The fake finds content by path; a provider finds it by id, also after another item took the path.
            provider.duringDownload = { provider.downloadByIdCalls.toList().forEach { (id, path) -> provider.files[path] = contentOf.getValue(id).toByteArray() } }
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = root,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = ProgressReporter.Silent,
                syncDirection = direction,
                streamingReconciliation = streaming,
            ).syncOnce()
            cloud.putAll(provider.files)
            val sent = provider.uploadedPaths.map { "up $it" } + provider.deletedPaths.map { "del $it" } + provider.movedPaths.map { "mv $it" } + provider.createdFolders.map { "mk $it" }
            return state(sent).also(::assertNoneCrossed)
        }

        private fun assertNoneCrossed(state: State) {
            for ((path, id) in state.rows) if (state.local[path] != "my edit") contentOf[id]?.let { assertEquals(it, state.local[path], "streaming=$streaming: $path is in sync as $id; $state") }
        }

        private fun state(sent: List<String>) =
            State(
                local = Files.walk(root).use { w -> w.filter { it.isRegularFile() }.toList().associate { stamp("/" + root.relativize(it).toString().replace('\\', '/')) to it.readText() } }.toSortedMap(),
                rows = db.getAllEntries().filter { !it.isFolder }.associate { stamp(it.path) to stamp(it.remoteId.orEmpty()) + if (it.isHydrated) "" else ", no content" }.toSortedMap(),
                sent = sent.map(::stamp).sorted(),
            )

        private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local")

        override fun close() = db.close()
    }

    /**
     * Syncs [synced], then the delta [pages], then twice without news, buffered and streamed: both end each pass in the same
     * state, and no file here is in sync as an item whose content it does not have. Returns the state after each pass.
     */
    private suspend fun follow(
        synced: List<CloudItem>,
        vararg pages: List<CloudItem>,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        beforeDelta: (Mirror) -> Unit = {},
        beforePage: suspend (Mirror, FakeCloudProvider, Int) -> Unit = { _, _, _ -> },
    ): List<State> {
        val (buffered, streamed) =
            listOf(false, true).map { streaming ->
                Mirror(streaming, direction).use { mirror ->
                    mirror.pass(listOf(synced), SyncDirection.BIDIRECTIONAL)
                    beforeDelta(mirror)
                    listOf(mirror.pass(pages.toList()) { provider, page -> beforePage(mirror, provider, page) }) + List(2) { mirror.pass(listOf(emptyList())) }
                }
            }
        assertEquals(buffered, streamed, "streamed and buffered")
        return streamed
    }

    /** [follow], and the delta is here in the end; nothing is uploaded, deleted or moved in the cloud. */
    private suspend fun assertFollowed(
        local: Map<String, String>,
        synced: List<CloudItem>,
        vararg pages: List<CloudItem>,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        beforePage: suspend (Mirror, FakeCloudProvider, Int) -> Unit = { _, _, _ -> },
    ) {
        val states = follow(synced, *pages, direction = direction, beforePage = beforePage)
        assertEquals(local.toSortedMap(), states.last().local)
        assertEquals(emptyList(), states.flatMap { it.sent })
    }

    private suspend fun Mirror.awaitLanded(
        path: String,
        hash: String,
    ) = withContext(Dispatchers.IO) { withTimeout(30_000) { while (db.getEntry(path)?.takeIf { it.isHydrated }?.remoteHash != "hash-$hash") yield() } }

    private fun file(
        path: String,
        content: String,
        id: String,
        version: Long = 0,
    ) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version), null, "hash-$content", null)

    private fun folder(
        path: String,
        id: String,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private fun CloudItem.gone() = copy(deleted = true)

    private val a = listOf(file("/a", "old", "A"))
    private val aIsB = file("/b", "old", "A")
    private val newA = file("/a", "newer", "N")
    private val bothFiles = mapOf("/a" to "newer", "/b" to "old")

    // Pages between two that matter: a page is planned when the one after it has arrived.
    private val p = listOf(file("/p", "p", "P"))
    private val q = listOf(file("/q", "q", "Q"))
    private val pq = mapOf("/p" to "p", "/q" to "q")

    private val o = listOf(folder("/o", "F"), file("/o/x", "x1", "X"))
    private val oIsN = listOf(folder("/n", "F"), file("/n/x", "x1", "X"))
    private val newO = folder("/o", "G")
    private val jInNewO = file("/o/j", "jj", "J")
    private val xInNewO = file("/o/x", "other", "J")
    private val bothFolders = mapOf("/n/x" to "x1", "/o/j" to "jj")

    @Test
    fun `a new file at the old name of a renamed file crosses no content`() = runTest { assertFollowed(bothFiles, a, listOf(aIsB, newA)) }

    @Test
    fun `a rename on an earlier page than the new file crosses no content`() = runTest { assertFollowed(bothFiles + pq, a, listOf(aIsB), p, q, listOf(newA)) }

    @Test
    fun `a new file on an earlier page than the rename crosses no content`() = runTest { assertFollowed(bothFiles + pq, a, listOf(newA), p, q, listOf(aIsB)) }

    @Test
    fun `a download-only pass crosses no content`() = runTest { assertFollowed(bothFiles + pq, a, listOf(newA), p, q, listOf(aIsB), direction = SyncDirection.DOWNLOAD) }

    @Test
    fun `an edit streamed before the rename goes with the old file, and the new file still arrives in that pass`() =
        runTest {
            Mirror(streaming = true, SyncDirection.BIDIRECTIONAL).use { mirror ->
                mirror.pass(listOf(a))
                val pages = listOf(listOf(file("/a", "edited", "A", 60)), p, q, listOf(file("/b", "edited", "A", 60), newA))
                val state = mirror.pass(pages) { _, page -> if (page == 4) mirror.awaitLanded("/a", "edited") }
                assertEquals(mapOf("/a" to "newer", "/b" to "edited") + pq, state.local)
                assertEquals(emptyList(), state.sent + mirror.pass(listOf(emptyList())).sent)
            }
        }

    @Test
    fun `a chain of renames with a new file at the first name ends as with the buffered gather`() =
        runTest {
            val c = file("/c", "bbbb", "B")
            follow(a + file("/b", "bbbb", "B"), listOf(c, aIsB, newA))
            follow(a + file("/b", "bbbb", "B"), listOf(newA), p, listOf(aIsB), q, listOf(c))
        }

    @Test
    fun `a rename with an edit and a new file at the old name end as with the buffered gather`() =
        runTest { follow(a, listOf(newA), p, q, listOf(file("/b", "edited", "A", 60))) }

    @Test
    fun `a new folder at the old name of a renamed folder keeps its file`() = runTest { assertFollowed(bothFolders, o, oIsN + newO + jInNewO) }

    @Test
    fun `a new folder on an earlier page than the rename keeps its file`() = runTest { assertFollowed(bothFolders + pq, o, listOf(newO, jInNewO), p, q, oIsN) }

    @Test
    fun `a file that landed before its new folder is known is fetched again after the move`() =
        runTest { assertFollowed(bothFolders + pq, o, listOf(jInNewO), p, q, oIsN + newO) { mirror, _, page -> if (page == 4) mirror.awaitLanded("/o/j", "jj") } }

    @Test
    fun `a file still being fetched when its new folder becomes known is fetched again after the move`() =
        runTest {
            val gate = CompletableDeferred<Unit>()
            val (r, t) = listOf(file("/r", "r", "R"), file("/t", "t", "T"))
            assertFollowed(bothFolders + pq + mapOf("/r" to "r", "/t" to "t"), o, listOf(jInNewO), p, q, oIsN + newO, listOf(r), listOf(t)) { _, provider, page ->
                if (page == 1) provider.downloadGates["/o/j"] = gate
                if (page == 6) gate.complete(Unit)
            }
        }

    @Test
    fun `an edit made here after such a file landed is kept`() =
        runTest {
            Mirror(streaming = true, SyncDirection.BIDIRECTIONAL).use { mirror ->
                mirror.pass(listOf(o))
                mirror.pass(listOf(listOf(jInNewO), p, q, oIsN + newO)) { _, page ->
                    if (page == 4) mirror.awaitLanded("/o/j", "jj").also { mirror.root.resolve("o/j").writeText("my edit") }
                }
                assertEquals(mapOf("/n/j" to "my edit", "/n/x" to "x1", "/o/j" to "jj") + pq, mirror.pass(listOf(emptyList())).local)
            }
        }

    @Test
    fun `a file of the same name in the new folder does not replace the renamed folder's`() =
        runTest {
            assertEquals(mapOf("/n/x" to "x1", "/o/x" to "other"), follow(o, oIsN + newO + xInNewO).last().local)
            assertEquals(mapOf("/n/x" to "x1", "/o/x" to "other") + pq, follow(o, listOf(newO, xInNewO), p, q, oIsN).last().local)
        }

    @Test
    fun `a new folder at the old name of a renamed file keeps its file`() =
        runTest { follow(a, listOf(folder("/a", "G"), file("/a/x", "x1", "X")), p, q, listOf(aIsB)).last().local.let { assertEquals(mapOf("/a/x" to "x1", "/b" to "old") + pq, it) } }

    @Test
    fun `an item that replaces a deleted one at its path arrives, whichever page has the delete`() =
        runTest {
            for (pages in listOf(listOf(a.map { it.gone() }, p, q, listOf(newA)), listOf(listOf(newA), p, q, a.map { it.gone() }))) {
                assertFollowed(mapOf("/a" to "newer") + pq, a, *pages.toTypedArray())
            }
            assertFollowed(mapOf("/o/x" to "other") + pq, o, o.reversed().map { it.gone() }, p, q, listOf(newO, xInNewO))
        }

    @Test
    fun `a delete of the old folder does not take a file moved into the new folder of its name`() =
        runTest {
            val z = file("/z", "zz", "Z")
            assertFollowed(mapOf("/o/z" to "zz") + pq, o + z, o.reversed().map { it.gone() }, p, q, listOf(newO, file("/o/z", "zz", "Z")))
        }

    @Test
    fun `guard - a renamed file that a later page deletes is deleted here`() =
        runTest {
            assertFollowed(pq, a, listOf(aIsB), p, q, a.map { it.gone() })
            assertFollowed(mapOf("/a" to "newer") + pq, a, listOf(aIsB, newA), p, q, a.map { it.gone() })
        }

    @Test
    fun `guard - a new file that a later page deletes again leaves the old file alone`() =
        runTest {
            // One pass: such a tombstone makes the next one list everything.
            for (streaming in listOf(false, true)) {
                Mirror(streaming, SyncDirection.BIDIRECTIONAL).use { mirror ->
                    mirror.pass(listOf(a))
                    val state = mirror.pass(listOf(listOf(newA), p, q, listOf(newA.gone())))
                    assertEquals(State((mapOf("/a" to "old") + pq).toSortedMap(), sortedMapOf("/a" to "A", "/p" to "P", "/q" to "Q"), emptyList()), state, "streaming=$streaming")
                }
            }
        }

    @Test
    fun `an unsent edit of the old file is kept and not sent over the new one`() =
        runTest {
            for (taker in listOf(newA, file("/a", "old", "N"))) {
                for (pages in listOf(listOf(listOf(aIsB, taker)), listOf(listOf(taker), p, q, listOf(aIsB)))) {
                    lateinit var mirror: Mirror
                    val states = follow(a, *pages.toTypedArray(), beforeDelta = { it.root.resolve("a").writeText("my edit"); mirror = it })
                    assertEquals(taker.hash!!.removePrefix("hash-"), String(mirror.cloud.getValue("/a")), "the cloud's /a")
                    assertEquals(1, states.last().local.values.count { it == "my edit" }, "${states.last()}")
                    assertEquals("my edit", String(mirror.cloud.getValue("/b")), "it went up as the edit of its own file")
                }
            }
        }

    @Test
    fun `unrelated downloads and updates still start during the listing`() =
        runTest {
            val during = mutableListOf<String>()
            val updates = listOf(newA, file("/k", "k2", "K", 60), file("/o/x", "x22", "X", 60), file("/o/y", "y", "Y"))
            follow(a + o + file("/k", "k1", "K"), updates, p, q, listOf(aIsB)) { mirror, provider, page ->
                if (page == 4) {
                    for ((path, content) in listOf("/k" to "k2", "/o/x" to "x22", "/o/y" to "y", "/p" to "p")) mirror.awaitLanded(path, content)
                    during += provider.downloadByIdCalls.map { it.second }
                }
            }
            assertEquals(listOf("/k", "/o/x", "/o/y", "/p"), during.sorted())
        }
}
