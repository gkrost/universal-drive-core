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
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** One delta renames an item and brings a new one at its old name; the buffered gather. The guards pass on main, the others fail. */
class NewItemAtRenamedNameTest {
    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private var cloud = emptyMap<String, String>()
    private val sent = mutableListOf<String>()
    private var passes = 0

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("renamed-name")
        db = StateDatabase(TestScratch.directory("renamed-name-db").resolve("state.db")).also { it.initialize() }
    }

    @AfterTest
    fun tearDown() = db.close()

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

    private suspend fun pass(vararg delta: CloudItem) {
        val provider = FakeCloudProvider()
        cloud.forEach { (path, content) -> provider.files[path] = content.toByteArray() }
        provider.deltaItems = delta.toList()
        provider.deltaCursor = "cursor-${++passes}"
        SyncEngine(
            provider = provider,
            db = db,
            syncRoot = root,
            conflictPolicy = ConflictPolicy.KEEP_BOTH,
            reporter = ProgressReporter.Silent,
            streamingReconciliation = false,
        ).syncOnce()
        cloud = provider.files.mapValues { String(it.value) }
        // An upload of a file that is no longer there counts as uploaded in the fake, but leaves nothing in its files.
        sent += (provider.uploadedPaths.filter { it in provider.files }.map { "up $it" } + provider.deletedPaths.map { "del $it" } + provider.movedPaths.map { "mv $it" } + provider.createdFolders.map { "mk $it" }).map(::stamp)
    }

    private fun stamp(path: String) = path.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local")

    private fun local() =
        Files.walk(root).use { w -> w.filter { it.isRegularFile() }.toList().associate { stamp("/" + root.relativize(it).toString().replace('\\', '/')) to it.readText() } }.toSortedMap()

    /** Syncs [synced], applies [edit] here, delivers [delta], then runs ten passes without news. [ids]: the rows expected in the end. */
    private suspend fun follow(
        synced: List<CloudItem>,
        delta: List<CloudItem>,
        now: Map<String, String>,
        ids: Map<String, String>,
        expectedSent: List<String> = emptyList(),
        expectedLocal: Map<String, String> = now,
        edit: () -> Unit = {},
    ) {
        cloud = synced.filter { !it.isFolder }.associate { it.path to it.hash!!.removePrefix("hash-") }
        pass(*synced.toTypedArray())
        edit()
        cloud = now
        pass(*delta.toTypedArray())
        repeat(10) { pass() }
        assertEquals("local=${expectedLocal.toSortedMap()} sent=$expectedSent ids=${ids.toSortedMap()}", "local=${local()} sent=$sent ids=${db.getAllEntries().associate { stamp(it.path) to it.remoteId }.toSortedMap()}")
    }

    private val a = listOf(file("/a", "old", "A"))
    private val aIsB = file("/b", "old", "A")
    private val files = mapOf("/a" to "N", "/b" to "A")

    private val o = listOf(folder("/o", "F"), file("/o/x", "x1", "X"))
    private val oIsN = listOf(folder("/n", "F"), file("/n/x", "x1", "X"))
    private val newO = folder("/o", "G")

    @Test
    fun `1 - a new file with the content of the renamed one arrives`() =
        runTest { follow(a, listOf(aIsB, file("/a", "old", "N", 60)), mapOf("/a" to "old", "/b" to "old"), files) }

    @Test
    fun `1b - the same with the same modified time`() =
        runTest { follow(a, listOf(aIsB, file("/a", "old", "N")), mapOf("/a" to "old", "/b" to "old"), files) }

    @Test
    fun `2 - a file renamed and edited leaves no conflict copy when a new file takes its old name`() =
        runTest { follow(a, listOf(file("/b", "edited", "A", 60), file("/a", "newer", "N")), mapOf("/a" to "newer", "/b" to "edited"), files) }

    @Test
    fun `3 - an unsent edit of the renamed file goes up as its edit when a new file takes its old name`() =
        runTest {
            val upload = listOf("up /b")
            // The fake answers an upload with an id made from the path.
            follow(a, listOf(aIsB, file("/a", "newer", "N")), mapOf("/a" to "newer", "/b" to "old"), mapOf("/a" to "N", "/b" to "id-/b"), upload, mapOf("/a" to "newer", "/b" to "my edit")) {
                Files.writeString(root.resolve("a"), "my edit")
            }
        }

    @Test
    fun `4 - a new folder at the old name of a renamed folder is not created again in the cloud`() =
        runTest {
            val ids = mapOf("/n" to "F", "/n/x" to "X", "/o" to "G", "/o/j" to "J")
            follow(o, oIsN + newO + file("/o/j", "jj", "J"), mapOf("/n/x" to "x1", "/o/j" to "jj"), ids)
        }

    @Test
    fun `4b - the same when the new folder is empty`() =
        runTest { follow(o, oIsN + newO, mapOf("/n/x" to "x1"), mapOf("/n" to "F", "/n/x" to "X", "/o" to "G")) }

    @Test
    fun `5 - a file of the renamed folder keeps its row when the new folder has a file of its name`() =
        runTest {
            val ids = mapOf("/n" to "F", "/n/x" to "X", "/o" to "G", "/o/x" to "J")
            follow(o, oIsN + newO + file("/o/x", "other", "J"), mapOf("/n/x" to "x1", "/o/x" to "other"), ids)
        }

    @Test
    fun `guard - a new file with other content arrives and nothing is sent`() =
        runTest { follow(a, listOf(aIsB, file("/a", "newer", "N")), mapOf("/a" to "newer", "/b" to "old"), files) }

    @Test
    fun `guard - a renamed and edited file is followed when nothing takes its old name`() =
        runTest { follow(a, listOf(file("/b", "edited", "A", 60)), mapOf("/b" to "edited"), mapOf("/b" to "A")) }

    @Test
    fun `guard - an unsent edit of the renamed file goes up when nothing takes its old name`() =
        runTest {
            follow(a, listOf(aIsB), mapOf("/b" to "old"), mapOf("/b" to "id-/b"), listOf("up /b"), mapOf("/b" to "my edit")) { Files.writeString(root.resolve("a"), "my edit") }
        }

    @Test
    fun `guard - the missing file of case 1 arrives when the cloud delivers it again`() =
        runTest {
            val taker = file("/a", "old", "N", 60)
            cloud = mapOf("/a" to "old")
            pass(*a.toTypedArray())
            cloud = mapOf("/a" to "old", "/b" to "old")
            pass(aIsB, taker)
            repeat(2) { pass() }
            pass(taker)
            assertEquals(mapOf("/a" to "old", "/b" to "old"), local().toMap())
        }

    /** #1753 as it is on main. Kept here because a change of `applyMoveLocal` alone turns it into an upload of `/a`'s content over `/c`. */
    @Test
    fun `guard - in a chain of renames no content is uploaded over another item's`() =
        runTest {
            cloud = mapOf("/a" to "old", "/b" to "bbbb")
            pass(a.single(), file("/b", "bbbb", "B"))
            cloud = mapOf("/a" to "newer", "/b" to "old", "/c" to "bbbb")
            pass(file("/c", "bbbb", "B"), aIsB, file("/a", "newer", "N"))
            repeat(3) { pass() }
            assertEquals("bbbb", cloud["/c"])
        }
}
