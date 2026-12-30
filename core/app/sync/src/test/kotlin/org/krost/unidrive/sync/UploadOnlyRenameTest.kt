package org.krost.unidrive.sync

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.RemoteItemNotFoundException
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * #1751: an upload-only pass never moves local files, so an item another device renamed gets this computer's name back in the
 * cloud, by one move. Nothing is deleted there for it, nothing is left behind, and the pass says so.
 */
class UploadOnlyRenameTest {
    private class ProcessDied : Error("simulated process death")

    /** A cloud with ids: it knows where each item is now, and its delta names what changed, the engine's own changes with [echo] only. */
    private class Cloud(
        private val fake: FakeCloudProvider = FakeCloudProvider(),
    ) : CloudProvider by fake {
        val items = sortedMapOf<String, CloudItem>()
        val done = mutableListOf<String>()
        var echo = false
        var beforeMove: () -> Unit = {}
        var afterMove: () -> Unit = {}
        private val changed = LinkedHashMap<String, CloudItem>()
        private val bytes = HashMap<String, ByteArray>()
        private var tick = 0L

        fun tree() = items.filterValues { !it.isFolder }.mapValues { (_, item) -> String(bytes.getValue(item.id)) }.toSortedMap()

        fun ids() = items.mapValues { it.value.id }.toSortedMap()

        private fun changed(
            item: CloudItem,
            byEngine: Boolean,
        ) {
            if (!byEngine || echo) changed[item.id] = item
            fake.files.clear()
            for ((path, there) in items) bytes[there.id]?.let { fake.files[path] = it }
        }

        private fun put(
            path: String,
            id: String,
            content: ByteArray?,
            byEngine: Boolean,
        ): CloudItem {
            if (content != null) bytes[id] = content
            val hash = content?.let { "hash-" + String(it) }
            val item = CloudItem(id, path.substringAfterLast('/'), path, content?.size?.toLong() ?: 0, content == null, Instant.parse("2026-03-28T12:00:00Z").plusSeconds(++tick), null, hash, null)
            items[path] = item
            changed(item, byEngine)
            return item
        }

        fun folder(
            path: String,
            id: String,
        ) = put(path, id, null, false)

        fun file(
            path: String,
            content: String,
            id: String,
        ) = put(path, id, content.toByteArray(), false)

        /** Another device renames [from]; the delta names the children too when [withChildren]. */
        fun rename(
            from: String,
            to: String,
            withChildren: Boolean = true,
        ) = move(from, to, false, withChildren)

        fun remove(path: String) {
            for (at in items.keys.filter { it == path || it.startsWith("$path/") }) items.remove(at)!!.let { changed(it.copy(deleted = true), false) }
        }

        private fun move(
            from: String,
            to: String,
            byEngine: Boolean,
            withChildren: Boolean,
        ): CloudItem {
            for (at in items.keys.filter { it == from || it.startsWith("$from/") }) {
                val path = to + at.removePrefix(from)
                items[path] = items.remove(at)!!.copy(path = path, name = path.substringAfterLast('/'))
                if (at == from || withChildren) changed(items.getValue(path), byEngine)
            }
            changed(items.getValue(to), byEngine)
            return items.getValue(to)
        }

        override suspend fun getMetadata(path: String) = items[path] ?: throw RemoteItemNotFoundException("Item not found: $path")

        override suspend fun moveById(
            remoteId: String,
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem {
            beforeMove()
            val from = items.entries.firstOrNull { it.value.id == remoteId }?.key ?: throw RemoteItemNotFoundException("Item not found: $fromPath")
            if (toPath in items) throw ProviderException("Move target already exists: $toPath")
            val parent = toPath.substringBeforeLast('/')
            if (parent.isNotEmpty() && parent !in items) throw RemoteItemNotFoundException("Folder not found: $parent")
            done += "move $from $toPath"
            return move(from, toPath, true, true).also { afterMove() }
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            val id = existingRemoteId ?: items[remotePath]?.id ?: "new-$remotePath"
            val path = items.entries.firstOrNull { it.value.id == id }?.key ?: remotePath
            done += "upload $path"
            return put(path, id, Files.readAllBytes(localPath), true)
        }

        override suspend fun createFolder(path: String): CloudItem {
            done += "mkdir $path"
            return items[path] ?: put(path, "new-$path", null, true)
        }

        override suspend fun deleteById(
            remoteId: String,
            remotePath: String,
        ) {
            done += "delete $remotePath"
            items.entries.removeIf { it.value.id == remoteId }
        }

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage = DeltaPage(changed.values.toList(), "cursor-${++tick}", false).also { changed.clear() }
    }

    private lateinit var root: Path
    private lateinit var dbFile: Path
    private lateinit var db: StateDatabase
    private lateinit var cloud: Cloud
    private lateinit var logged: ListAppender<ILoggingEvent>
    private val logger = LoggerFactory.getLogger(UploadOnlyNames::class.java) as Logger
    private val warnings = mutableListOf<String>()
    private val reporter =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onWarning(message: String) {
                warnings += message
            }
        }

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("upload-only-rename")
        dbFile = TestScratch.directory("upload-only-rename-db").resolve("state.db")
        db = StateDatabase(dbFile).also { it.initialize() }
        cloud = Cloud()
        warnings.clear()
        logged = ListAppender<ILoggingEvent>().also { it.start() }
        logger.addAppender(logged)
    }

    @AfterTest
    fun tearDown() {
        logger.detachAppender(logged)
        db.close()
    }

    private suspend fun pass(
        direction: SyncDirection = SyncDirection.UPLOAD,
        propagateDeletes: Boolean = false,
        streaming: Boolean = false,
        on: StateDatabase = db,
    ) = SyncEngine(
        provider = cloud,
        db = on,
        syncRoot = root,
        conflictPolicy = ConflictPolicy.KEEP_BOTH,
        reporter = reporter,
        syncDirection = direction,
        propagateDeletes = propagateDeletes,
        streamingReconciliation = streaming,
    ).syncOnce(dryRun = on !== db)

    private suspend fun normalPass() = pass(SyncDirection.BIDIRECTIONAL)

    private fun write(
        name: String,
        content: String,
    ) {
        Files.writeString(root.resolve(name), content)
        Files.setLastModifiedTime(root.resolve(name), FileTime.from(Instant.now().plusSeconds(3600)))
    }

    private fun tree(): Map<String, String> =
        Files.walk(root).use { s -> s.filter { it.isRegularFile() }.toList().associate { "/" + root.relativize(it).toString().replace('\\', '/') to it.readText() } }.toSortedMap()

    private fun folders(): Set<String> = Files.walk(root).use { s -> s.filter { it != root && Files.isDirectory(it) }.toList().map { "/" + root.relativize(it).toString().replace('\\', '/') }.toSortedSet() }

    /** `/o` with two files and a file `/a`, synced; the cloud has ids F, X, Y and A. */
    private suspend fun synced() {
        cloud.folder("/o", "F")
        cloud.file("/o/x", "x1", "X")
        cloud.file("/o/y", "y22", "Y")
        cloud.file("/a", "a1", "A")
        normalPass()
    }

    /** Two more normal passes change nothing, and both sides, the rows and the marks agree. */
    private suspend fun assertSettled(what: String = "") {
        val sent = cloud.done.toList()
        repeat(2) { normalPass() }
        assertEquals(sent, cloud.done, "$what: a normal pass sends nothing more")
        assertEquals(cloud.tree(), tree(), what)
        assertEquals(cloud.items.filterValues { it.isFolder }.keys.toSet(), folders(), what)
        assertEquals<Map<String, String?>>(cloud.ids(), db.getAllEntries().associate { it.path to it.remoteId }.toSortedMap(), "$what: the rows")
        assertEquals(emptyList(), db.pendingLocalMarks(), what)
    }

    private suspend fun everyWay(test: suspend (what: String, upload: suspend () -> Unit) -> Unit) {
        for (echo in listOf(false, true)) for (deletes in listOf(false, true)) for (streaming in listOf(false, true)) {
            tearDown()
            setUp()
            synced()
            cloud.echo = echo
            test("echo=$echo propagateDeletes=$deletes streaming=$streaming") { pass(propagateDeletes = deletes, streaming = streaming) }
        }
    }

    private fun undone(
        from: String,
        to: String,
    ) = "$from was renamed to $to in the cloud. An upload-only pass keeps this computer's names, so it has the name $from there again. $KEEP"

    @Test
    fun `a renamed folder gets its old name back by one move and one warning`() =
        runTest {
            for (withChildren in listOf(true, false)) {
                everyWay { what, upload ->
                    cloud.rename("/o", "/n", withChildren)
                    upload()
                    assertEquals(emptyList(), cloud.done, "$what: the pass that learns of the rename sends nothing")
                    assertEquals(emptyList(), warnings, what)
                    repeat(3) { upload() }
                    assertEquals(listOf("move /n /o"), cloud.done, what)
                    assertEquals(listOf(undone("/o", "/n")), warnings, what)
                    assertSettled("$what withChildren=$withChildren")
                }
            }
        }

    @Test
    fun `a renamed file gets its old name back by one move and one warning`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/a", "/b")
                repeat(3) { upload() }
                assertEquals(listOf("move /b /a"), cloud.done, what)
                assertEquals(listOf(undone("/a", "/b")), warnings, what)
                assertSettled(what)
            }
        }

    @Test
    fun `a folder moved to another parent comes back`() =
        runTest {
            everyWay { what, upload ->
                cloud.folder("/d", "D")
                normalPass()
                cloud.rename("/o", "/d/n", withChildren = false)
                repeat(2) { upload() }
                assertEquals(listOf("move /d/n /o"), cloud.done, what)
                assertSettled(what)
            }
        }

    @Test
    fun `a folder renamed twice in the cloud comes back with one move`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/o", "/n", withChildren = false)
                upload()
                cloud.rename("/n", "/m", withChildren = false)
                repeat(2) { upload() }
                assertEquals("/o", cloud.items.entries.single { it.value.id == "F" }.key, what)
                assertEquals(1, cloud.done.count { it.startsWith("move") }, "$what ${cloud.done}")
                assertSettled(what)
            }
        }

    @Test
    fun `a folder and a subfolder renamed in it both come back`() =
        runTest {
            cloud.folder("/o", "F")
            cloud.folder("/o/c", "C")
            cloud.file("/o/c/w", "w1", "W")
            normalPass()
            cloud.rename("/o/c", "/o/d", withChildren = false)
            cloud.rename("/o", "/n", withChildren = false)
            repeat(2) { pass() }
            assertEquals(listOf("move /n /o", "move /o/d /o/c"), cloud.done)
            assertSettled()
        }

    @Test
    fun `a chain of renames is undone from its free end`() =
        runTest {
            cloud.file("/a", "a1", "A")
            cloud.file("/b", "b22", "B")
            normalPass()
            cloud.rename("/b", "/c")
            cloud.rename("/a", "/b")
            repeat(2) { pass() }
            assertEquals(mapOf("/a" to "a1", "/b" to "b22"), cloud.tree())
            assertEquals(2, cloud.done.size, "${cloud.done}")
        }

    @Test
    fun `an edit made here goes up under the old name into the same item`() =
        runTest {
            for (before in listOf(true, false)) {
                everyWay { what, upload ->
                    if (before) write("a", "edited")
                    if (before) write("o/x", "edited x")
                    cloud.rename("/a", "/b")
                    cloud.rename("/o", "/n")
                    upload()
                    if (!before) write("a", "edited")
                    if (!before) write("o/x", "edited x")
                    repeat(2) { upload() }
                    assertEquals(mapOf("/a" to "edited", "/o/x" to "edited x", "/o/y" to "y22"), cloud.tree(), "$what before=$before ${cloud.done}")
                    assertEquals("A", cloud.items["/a"]?.id, what)
                    assertTrue(cloud.done.none { it.startsWith("delete") || it.startsWith("mkdir") }, "$what ${cloud.done}")
                    assertSettled("$what before=$before")
                }
            }
        }

    @Test
    fun `a file edited on both sides loses neither version`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/a", "/b")
                cloud.file("/b", "their edit", "A")
                write("a", "my edit")
                repeat(3) { upload() }
                repeat(2) { normalPass() }
                assertEquals(setOf("their edit", "my edit"), cloud.tree().filterKeys { !it.startsWith("/o") }.values.toSet(), "$what ${cloud.done} ${cloud.tree()}")
                assertTrue(cloud.done.none { it.startsWith("delete") }, "$what ${cloud.done}")
            }
        }

    @Test
    fun `a file edited in the cloud only keeps the newer version`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/a", "/b")
                cloud.file("/b", "their edit", "A")
                repeat(3) { upload() }
                assertEquals("their edit", cloud.tree()["/a"], "$what ${cloud.done}")
                assertSettled(what)
            }
        }

    @Test
    fun `a file added here waits for the folder's name and goes up into the same folder`() =
        runTest {
            for (before in listOf(true, false)) {
                everyWay { what, upload ->
                    if (before) write("o/new", "new")
                    cloud.rename("/o", "/n", withChildren = false)
                    upload()
                    assertEquals(emptyList(), cloud.done, what)
                    if (before) assertEquals(1, warnings.count { "its changes here wait for the next pass" in it }, "$what $warnings")
                    if (!before) write("o/new", "new")
                    repeat(2) { upload() }
                    assertEquals(listOf("move /n /o", "upload /o/new"), cloud.done, what)
                    assertSettled("$what before=$before")
                }
            }
        }

    @Test
    fun `a file the user deleted here still goes up as a delete`() =
        runTest {
            cloud.folder("/o", "F")
            for (i in 1..6) cloud.file("/o/$i", "$i", "I$i")
            normalPass()
            cloud.rename("/o", "/n")
            pass(propagateDeletes = true)
            Files.delete(root.resolve("o/1"))
            pass(propagateDeletes = true)
            assertEquals(listOf("move /n /o", "delete /o/1"), cloud.done)
            assertSettled()
        }

    @Test
    fun `a folder the user deleted here is deleted in the cloud under its new name`() =
        runTest {
            synced()
            for (i in 1..6) cloud.file("/k$i", "$i", "K$i")
            normalPass()
            cloud.rename("/o", "/n")
            pass(propagateDeletes = true)
            root.resolve("o").toFile().deleteRecursively()
            repeat(2) { pass(propagateDeletes = true) }
            assertTrue("/n" !in cloud.items && "/o" !in cloud.items, "${cloud.done}")
            assertTrue(cloud.done.none { it.startsWith("move") || it.startsWith("mkdir") }, "${cloud.done}")
            assertEquals(emptyList(), warnings)
        }

    @Test
    fun `the user's own name wins over both`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/a", "/b")
                upload()
                Files.move(root.resolve("a"), root.resolve("q"))
                repeat(2) { upload() }
                assertEquals(listOf("move /b /q"), cloud.done, what)
                assertEquals(emptyList(), warnings, what)
                assertSettled(what)
            }
        }

    @Test
    fun `the user's own rename does not warn`() =
        runTest {
            synced()
            Files.move(root.resolve("a"), root.resolve("q"))
            repeat(2) { pass() }
            assertEquals(listOf("move /a /q"), cloud.done)
            assertEquals(emptyList(), warnings)
        }

    @Test
    fun `an old name another item has in the cloud is left alone, and changes wait for a normal sync`() =
        runTest {
            for (delivered in listOf(true, false)) {
                everyWay { what, upload ->
                    // A streamed file lands in the folder that still has the old name here, with or without an undo (#1768).
                    if (delivered && "streaming=true" in what) return@everyWay
                    cloud.rename("/o", "/n")
                    if (delivered) cloud.folder("/o", "G")
                    if (delivered) cloud.file("/o/x", "theirs", "T")
                    upload()
                    if (!delivered) cloud.folder("/o", "G")
                    if (!delivered) cloud.file("/o/x", "theirs", "T")
                    write("o/x", "edited x")
                    val before = cloud.tree()
                    repeat(2) { upload() }
                    assertEquals(emptyList(), cloud.done, what)
                    assertEquals(before, cloud.tree(), what)
                    assertTrue(warnings.isNotEmpty() && warnings.all { "another item has the name /o there now. Run a normal sync" in it || "wait for the next pass" in it }, "$what $warnings")

                    repeat(2) { normalPass() }
                    assertEquals(mapOf("/a" to "a1", "/n/x" to "edited x", "/n/y" to "y22", "/o/x" to "theirs"), tree(), "$what delivered=$delivered")
                    assertEquals(tree(), cloud.tree(), what)
                    assertTrue(cloud.done.none { it.startsWith("delete") }, "$what ${cloud.done}")
                }
            }
        }

    @Test
    fun `two swapped names are left alone`() =
        runTest {
            cloud.file("/a", "a1", "A")
            cloud.file("/b", "b22", "B")
            normalPass()
            cloud.rename("/a", "/t")
            cloud.rename("/b", "/a")
            cloud.rename("/t", "/b")
            repeat(2) { pass(propagateDeletes = true) }
            assertEquals(emptyList(), cloud.done)
            assertEquals(mapOf("/a" to "b22", "/b" to "a1"), cloud.tree())
            assertEquals(2, warnings.size, "$warnings")
        }

    @Test
    fun `a name that is here twice is left alone`() =
        runTest {
            synced()
            cloud.rename("/o", "/n")
            pass()
            Files.createDirectory(root.resolve("n"))
            write("n/mine", "mine")
            pass(propagateDeletes = true)
            assertEquals(emptyList(), cloud.done)
            assertTrue("there is a /n on this computer as well" in warnings.single(), "$warnings")
        }

    @Test
    fun `a move that fails sends nothing and is tried again`() =
        runTest {
            everyWay { what, upload ->
                cloud.rename("/o", "/n")
                write("o/x", "edited x")
                upload()
                warnings.clear()
                cloud.beforeMove = { throw ProviderException("busy") }
                upload()
                assertEquals(emptyList(), cloud.done, what)
                assertTrue("failed (busy). The next upload-only pass tries again." in warnings.single(), "$what $warnings")
                cloud.beforeMove = {}
                upload()
                assertEquals(listOf("move /n /o", "upload /o/x"), cloud.done, what)
                assertSettled(what)
            }
        }

    @Test
    fun `a pass that dies before or after the move is finished by the next one`() =
        runTest {
            for (after in listOf(false, true)) for (withChildren in listOf(false, true)) for (next in SyncDirection.entries - SyncDirection.DOWNLOAD) {
                tearDown()
                setUp()
                synced()
                cloud.echo = true
                cloud.rename("/o", "/n", withChildren)
                pass()
                if (after) cloud.afterMove = { throw ProcessDied() } else cloud.beforeMove = { throw ProcessDied() }
                assertFailsWith<ProcessDied> { pass(propagateDeletes = true) }
                cloud.afterMove = {}
                cloud.beforeMove = {}
                pass(next)
                val what = "after=$after withChildren=$withChildren next=$next"
                val name = if (next == SyncDirection.UPLOAD || after) "/o" else "/n"
                assertEquals("F", cloud.items[name]?.id, "$what ${cloud.done}")
                assertTrue(cloud.done.all { it == "move /n /o" } && cloud.done.size <= 1, "$what ${cloud.done}")
                assertSettled(what)
            }
        }

    @Test
    fun `a dry run says what a real one would do and changes nothing`() =
        runTest {
            synced()
            cloud.rename("/o", "/n")
            pass()
            val copy = StateDatabase.snapshotOf(dbFile)
            pass(on = copy)
            copy.close()
            assertEquals(emptyList(), cloud.done)
            assertEquals("F", cloud.items["/n"]?.id)
            assertEquals(listOf("/n"), db.pendingLocalMarks().map { it.first.path })
            assertEquals(listOf(undone("/o", "/n")), warnings)
        }

    @Test
    fun `the log names the paths by their hash`() =
        runTest {
            synced()
            cloud.rename("/o", "/n")
            repeat(2) { pass() }
            val lines = logged.list.filter { it.level == Level.WARN }.map { it.formattedMessage }
            assertEquals(1, lines.size, "$lines")
            assertFalse(lines.single().contains("/o") || lines.single().contains("/n"), lines.single())
        }

    @Test
    fun `a normal pass follows the rename and does not warn`() =
        runTest {
            synced()
            cloud.rename("/o", "/n")
            pass()
            normalPass()
            assertEquals(emptyList(), cloud.done)
            assertEquals(emptyList(), warnings)
            assertSettled()
        }

    private companion object {
        const val KEEP = "To keep a new name from the cloud, run a normal sync before the next upload-only one."
    }
}
