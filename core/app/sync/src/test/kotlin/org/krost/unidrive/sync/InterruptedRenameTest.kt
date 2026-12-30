package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.PendingLocal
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
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * #1751: the merge gives a renamed item's row its new path before the file on disk moves. A pass that ends in between used to
 * leave a state the next pass read as the user's own change, and it moved or deleted the renamed item in the cloud.
 */
class InterruptedRenameTest {
    // Stands in for a process that dies: an Error passes every `catch (e: Exception)` of the engine.
    private class ProcessDied : Error("simulated process death")

    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("interrupted-pass")
        db = StateDatabase(TestScratch.directory("interrupted-pass-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private fun engine(
        streaming: Boolean = false,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        reporter: ProgressReporter = ProgressReporter.Silent,
        placeholder: PlaceholderManager = PlaceholderManager(root),
    ) = SyncEngine(
        provider = provider,
        db = db,
        syncRoot = root,
        conflictPolicy = ConflictPolicy.KEEP_BOTH,
        reporter = reporter,
        placeholder = placeholder,
        syncDirection = direction,
        streamingReconciliation = streaming,
    )

    // onActionCount is the first report after the merge and before any action runs.
    private val diesAfterTheMerge =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onActionCount(
                total: Int,
                preFilterTotal: Int,
                filterReason: String?,
            ) = throw ProcessDied()
        }

    private fun file(
        path: String,
        content: String,
        version: Int = 1,
        id: String = "id-$path",
    ): CloudItem {
        provider.files[path] = content.toByteArray()
        return CloudItem(
            id = id,
            name = path.substringAfterLast('/'),
            path = path,
            size = content.length.toLong(),
            isFolder = false,
            modified = Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version * 60L),
            created = Instant.parse("2026-03-28T10:00:00Z"),
            hash = "hash-$content",
            mimeType = null,
        )
    }

    private fun folder(
        path: String,
        id: String = "id-$path",
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private fun deliver(
        cursor: String,
        vararg items: CloudItem,
    ) {
        provider.deltaItems = items.toList()
        provider.deltaCursor = cursor
    }

    private fun edit(
        name: String,
        content: String,
    ) {
        Files.writeString(root.resolve(name), content)
        Files.setLastModifiedTime(root.resolve(name), FileTime.from(Instant.now().plusSeconds(3600)))
    }

    private fun tree(): Map<String, String> =
        Files.walk(root).use { s ->
            s.filter { it.isRegularFile() }.toList().associate {
                it.relativeTo(root).toString().replace('\\', '/').replace(Regex("\\d{8}T\\d{6}"), "STAMP") to it.readText()
            }
        }.toSortedMap()

    private suspend fun assertRenameSurvives(
        what: String,
        expected: Map<String, String>,
        streaming: Boolean = false,
        interrupted: suspend () -> Unit,
    ) {
        interrupted()
        engine(streaming).syncOnce()
        assertEquals(emptyList(), provider.deletedPaths.toList(), "$what: nothing is deleted in the cloud")
        assertEquals(emptyList(), provider.movedPaths.toList(), "$what: nothing is moved in the cloud")
        assertEquals(emptyList(), provider.uploadedPaths.toList(), "$what: nothing is uploaded")
        assertEquals(expected, tree(), what)
    }

    private suspend fun folderRenamedInTheCloud(vararg others: CloudItem) {
        deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), *others)
        engine().syncOnce()
        file("/n/x", "x1")
        file("/n/y", "y1")
        provider.files -= listOf("/o/x", "/o/y")
        deliver("cursor-2", folder("/n", "id-/o"))
    }

    private val renamedFolder = mapOf("n/x" to "x1", "n/y" to "y1")

    @Test
    fun `a folder rename from the cloud survives a pass killed before it moved the folder on disk`() =
        runTest {
            folderRenamedInTheCloud()
            assertRenameSurvives("folder alone, killed", renamedFolder) {
                assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            }
        }

    @Test
    fun `a folder rename survives a killed pass with streaming reconciliation`() =
        runTest {
            folderRenamedInTheCloud()
            assertRenameSurvives("folder alone, killed, streaming", renamedFolder, streaming = true) {
                assertFailsWith<ProcessDied> { engine(streaming = true, reporter = diesAfterTheMerge).syncOnce() }
            }
        }

    @Test
    fun `a folder rename delivered with its children survives a killed pass`() =
        runTest {
            deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"))
            engine().syncOnce()
            provider.files -= listOf("/o/x", "/o/y")
            deliver("cursor-2", folder("/n", "id-/o"), file("/n/x", "x1", 1, "id-/o/x"), file("/n/y", "y1", 1, "id-/o/y"))
            assertRenameSurvives("folder with children, killed", renamedFolder) {
                assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            }
        }

    @Test
    fun `a file rename from the cloud survives a pass killed before it moved the file on disk`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"))
            engine().syncOnce()
            provider.files -= "/a"
            deliver("cursor-2", file("/a2", "a1", 1, "id-/a"))
            assertRenameSurvives("file, killed", mapOf("a2" to "a1")) {
                assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            }
        }

    @Test
    fun `a file renamed and edited in the cloud survives a killed pass`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"))
            engine().syncOnce()
            provider.files -= "/a"
            deliver("cursor-2", file("/a2", "a2", 2, "id-/a"))
            assertRenameSurvives("file with edit, killed", mapOf("a2" to "a2")) {
                assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            }
        }

    @Test
    fun `a folder rename survives a pass the delete safeguard stopped, without any kill`() =
        runTest {
            val many = (1..60).map { file("/f$it", "f$it") }
            deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), *many.toTypedArray())
            engine().syncOnce()
            file("/n/x", "x1")
            file("/n/y", "y1")
            provider.files -= listOf("/o/x", "/o/y")
            deliver("cursor-2", folder("/n", "id-/o"), *many.map { it.copy(deleted = true) }.toTypedArray())
            assertFailsWith<SafeguardTrippedException> { engine().syncOnce() }
            engine().syncOnce(forceDelete = true)
            assertEquals(emptyList(), provider.deletedPaths.toList(), "nothing is deleted in the cloud")
            assertEquals(renamedFolder, tree())
        }

    @Test
    fun `a folder rename survives an upload-only pass`() =
        runTest {
            folderRenamedInTheCloud()
            assertRenameSurvives("folder alone, upload-only pass", renamedFolder) {
                engine(direction = SyncDirection.UPLOAD).syncOnce()
            }
        }

    // ---- what the mark does to the passes and changes that follow ----

    private suspend fun fileRenamedThenKilled(edited: Boolean = false) {
        deliver("cursor-1", file("/a", "a1"))
        engine().syncOnce()
        provider.files -= "/a"
        deliver("cursor-2", if (edited) file("/a2", "a2", 2, "id-/a") else file("/a2", "a1", 1, "id-/a"))
        assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
    }

    private suspend fun folderRenamedThenKilled(vararg others: CloudItem) {
        folderRenamedInTheCloud(*others)
        assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
    }

    private suspend fun passesWithNothingNew() {
        engine().syncOnce()
        deliver("cursor-3")
        engine().syncOnce()
    }

    private fun gone(
        path: String,
        id: String,
        isFolder: Boolean = false,
    ) = folder(path, id).copy(isFolder = isFolder, deleted = true)

    private fun nothingSent() = assertEquals(emptyList(), provider.deletedPaths + provider.movedPaths + provider.uploadedPaths + provider.createdFolders)

    @Test
    fun `an applied move leaves no mark, whether its pass was interrupted or not`() =
        runTest {
            deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/a", "a1"))
            engine().syncOnce()
            deliver("cursor-2", folder("/n", "id-/o"), file("/n/x", "x1", 1, "id-/o/x"), file("/a2", "a1", 1, "id-/a"))
            engine().syncOnce()
            assertEquals(emptyList(), db.pendingLocalMarks(), "after a pass that ran through")

            deliver("cursor-3", folder("/m", "id-/o"), file("/m/x", "x1", 1, "id-/o/x"), file("/a3", "a1", 1, "id-/a"))
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            assertEquals(setOf("/m", "/a3"), db.pendingLocalMarks().map { it.first.path }.toSet(), "a folder's mark covers what lies below it")
            engine().syncOnce()
            assertEquals(emptyList(), db.pendingLocalMarks(), "after the recovery")
            assertEquals(mapOf("a3" to "a1", "m/x" to "x1"), tree())
        }

    @Test
    fun `an edit made before the killed pass goes up under the new name`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"))
            engine().syncOnce()
            edit("a", "my edit")
            deliver("cursor-2", file("/a2", "a1", 1, "id-/a"))
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            passesWithNothingNew()

            assertEquals(mapOf("a2" to "my edit"), tree())
            assertEquals("my edit", String(provider.files.getValue("/a2")))
            assertEquals(listOf("/a2"), provider.uploadedPaths.toList())
        }

    @Test
    fun `an edit on both sides of an interrupted rename keeps both versions`() =
        runTest {
            fileRenamedThenKilled(edited = true)
            edit("a", "my edit")
            passesWithNothingNew()

            assertEquals("a2", String(provider.files.getValue("/a2")), "the newer cloud version is not overwritten")
            assertEquals(mapOf("a2" to "a2", "a2.conflict-local-STAMP" to "my edit"), tree())
        }

    @Test
    fun `a file the user deletes before the next pass is deleted in the cloud, not fetched again`() =
        runTest {
            fileRenamedThenKilled()
            Files.delete(root.resolve("a"))
            passesWithNothingNew()

            assertEquals(listOf("/a2"), provider.deletedPaths.toList())
            assertEquals(emptyMap(), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `a file the user renames before the next pass keeps the user's name on both sides`() =
        runTest {
            fileRenamedThenKilled()
            Files.move(root.resolve("a"), root.resolve("mine"))
            passesWithNothingNew()

            assertEquals(mapOf("mine" to "a1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
            assertEquals("a1", String(provider.files.getValue("/mine")))
            assertTrue("/a2" !in provider.files || "/a2" in provider.deletedPaths, "one file in the cloud, under the user's name")
        }

    @Test
    fun `a folder the user deletes or renames before the next pass follows the user, rows below it included`() =
        runTest {
            val others = (1..6).map { file("/k$it", "k$it") }
            folderRenamedThenKilled(*others.toTypedArray())
            Files.move(root.resolve("o"), root.resolve("mine"))
            passesWithNothingNew()
            assertEquals(mapOf("mine/x" to "x1", "mine/y" to "y1"), tree().filterKeys { !it.startsWith("k") })
            assertEquals(setOf("x1", "y1"), provider.files.filterKeys { it.startsWith("/mine/") }.values.map { String(it) }.toSet(), "the cloud holds the user's folder")

            tearDown()
            setUp()
            folderRenamedThenKilled(*others.toTypedArray())
            root.resolve("o").toFile().deleteRecursively()
            passesWithNothingNew()
            assertTrue("/n" in provider.deletedPaths, "${provider.deletedPaths}")
            assertEquals(emptyList(), provider.createdFolders.toList())
            assertEquals(emptyMap(), tree().filterKeys { !it.startsWith("k") })
        }

    @Test
    fun `a file the user moved to the new name by hand is left alone`() =
        runTest {
            fileRenamedThenKilled()
            Files.move(root.resolve("a"), root.resolve("a2"))
            passesWithNothingNew()

            nothingSent()
            assertEquals(mapOf("a2" to "a1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `a rename and a delete by the user after the recovery still go up`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"), file("/b", "b1"))
            engine().syncOnce()
            provider.files -= listOf("/a", "/b")
            deliver("cursor-2", file("/a2", "a1", 1, "id-/a"), file("/b2", "b1", 1, "id-/b"))
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            passesWithNothingNew()
            nothingSent()

            Files.move(root.resolve("a2"), root.resolve("a"))
            Files.delete(root.resolve("b2"))
            engine().syncOnce()

            assertEquals(listOf("/a2" to "/a"), provider.movedPaths.toList(), "also when the user goes back to the old name")
            assertEquals(listOf("/b2"), provider.deletedPaths.toList())
            assertEquals(mapOf("a" to "a1"), tree())
        }

    @Test
    fun `a second rename in the cloud before the next pass wins over the first`() =
        runTest {
            fileRenamedThenKilled()
            deliver("cursor-3", file("/a3", "a1", 1, "id-/a"))
            engine().syncOnce()

            nothingSent()
            assertEquals(mapOf("a3" to "a1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `a second killed pass with a second rename still finds the file at its first name`() =
        runTest {
            folderRenamedInTheCloud()
            repeat(2) { assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() } }
            file("/m/x", "x1")
            file("/m/y", "y1")
            deliver("cursor-3", folder("/m", "id-/o"))
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            engine().syncOnce()

            nothingSent()
            assertEquals(mapOf("m/x" to "x1", "m/y" to "y1"), tree())
        }

    @Test
    fun `an item renamed back in the cloud before the next pass stays where it is`() =
        runTest {
            fileRenamedThenKilled()
            deliver("cursor-3", file("/a", "a1"))
            engine().syncOnce()

            nothingSent()
            assertEquals(mapOf("a" to "a1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `an item deleted in the cloud before the next pass is deleted here and not sent back`() =
        runTest {
            fileRenamedThenKilled()
            deliver("cursor-3", gone("/a2", "id-/a"))
            engine().syncOnce()
            engine().syncOnce()

            nothingSent()
            assertEquals(emptyMap(), tree())
        }

    @Test
    fun `a folder deleted in the cloud before the next pass is deleted here, and a new local file in it is kept`() =
        runTest {
            // Enough other files that the delete safeguard stays quiet.
            val others = (1..6).map { file("/k$it", "k$it") }
            folderRenamedThenKilled(*others.toTypedArray())
            Files.writeString(root.resolve("o/new"), "mine")
            deliver("cursor-3", gone("/n", "id-/o", isFolder = true), gone("/n/x", "id-/o/x"), gone("/n/y", "id-/o/y"))
            engine().syncOnce()
            engine().syncOnce()

            assertEquals(mapOf("n/new" to "mine"), tree().filterKeys { !it.startsWith("k") })
            assertEquals(emptyList(), provider.deletedPaths.toList())
            assertEquals(listOf("/n/new"), provider.uploadedPaths.toList())
        }

    @Test
    fun `a file that took the new name here is kept beside the renamed one`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                fileRenamedThenKilled()
                edit("a2", "somebody else's file")
                engine(streaming).syncOnce()
                deliver("cursor-3")
                engine(streaming).syncOnce()

                assertEquals(mapOf("a2" to "a1", "a2.conflict-local-STAMP" to "somebody else's file"), tree(), "streaming=$streaming")
                assertEquals("a1", String(provider.files.getValue("/a2")), "streaming=$streaming")
            }
        }

    @Test
    fun `moves below, out of and into renamed folders are all finished`() =
        runTest {
            deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), file("/a", "a1"), file("/b", "b1"))
            engine().syncOnce()
            deliver(
                "cursor-2",
                folder("/n", "id-/o"), file("/n/x2", "x1", 1, "id-/o/x"), file("/y", "y1", 1, "id-/o/y"),
                folder("/new"), file("/new/a", "a1", 1, "id-/a"), file("/c", "b1", 1, "id-/b"), file("/b", "b2", 2, "id-b2"),
            )
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            engine().syncOnce()

            nothingSent()
            assertEquals(mapOf("b" to "b2", "c" to "b1", "n/x2" to "x1", "new/a" to "a1", "y" to "y1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `an interrupted swap of two names loses neither content`() =
        runTest {
            for (streaming in listOf(false, true)) {
                tearDown()
                setUp()
                deliver("cursor-1", file("/a", "a1"), file("/b", "b11"))
                engine().syncOnce()
                deliver("cursor-2", file("/a", "b11", 1, "id-/b"), file("/b", "a1", 1, "id-/a"))
                assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
                engine(streaming).syncOnce()
                deliver("cursor-3")
                engine(streaming).syncOnce()

                assertEquals(listOf("b11", "a1"), listOf("/a", "/b").map { String(provider.files.getValue(it)) }, "streaming=$streaming: the cloud keeps the swap")
                assertEquals(setOf("a1", "b11"), tree().values.toSet(), "streaming=$streaming")
            }
        }

    @Test
    fun `a pass killed right after the move on disk is finished by the next one`() =
        runTest {
            folderRenamedInTheCloud()
            val diesAfterTheMove =
                object : PlaceholderManager(root) {
                    override fun moveLocal(
                        source: Path,
                        target: Path,
                        replaceExisting: Boolean,
                    ) {
                        super.moveLocal(source, target, replaceExisting)
                        throw ProcessDied()
                    }
                }
            assertFailsWith<ProcessDied> { engine(placeholder = diesAfterTheMove).syncOnce() }
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            passesWithNothingNew()

            nothingSent()
            assertEquals(renamedFolder, tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `a pass killed after any of its actions leaves a rename the next pass finishes`() =
        runTest {
            for (at in 1..4) {
                tearDown()
                setUp()
                deliver("cursor-1", folder("/o"), file("/o/x", "x1"), file("/a", "a1"))
                engine().syncOnce()
                deliver("cursor-2", folder("/n", "id-/o"), file("/n/x", "x1", 1, "id-/o/x"), file("/n/z", "z1"), folder("/d"), file("/d/a", "a1", 1, "id-/a"))
                var actions = 0
                val diesInPassOne =
                    object : ProgressReporter by ProgressReporter.Silent {
                        override fun onActionProgress(
                            index: Int,
                            total: Int,
                            action: String,
                            path: String,
                        ) {
                            if (++actions == at) throw ProcessDied()
                        }
                    }
                assertFailsWith<ProcessDied> { engine(reporter = diesInPassOne).syncOnce() }
                passesWithNothingNew()

                nothingSent()
                assertEquals(mapOf("d/a" to "a1", "n/x" to "x1", "n/z" to "z1"), tree(), "killed after action $at")
                assertEquals(emptyList(), db.pendingLocalMarks(), "killed after action $at")
            }
        }

    @Test
    fun `a move that fails in the recovery is retried like any failed move`() =
        runTest {
            fileRenamedThenKilled()
            val open =
                object : PlaceholderManager(root) {
                    override fun moveLocal(
                        source: Path,
                        target: Path,
                        replaceExisting: Boolean,
                    ): Unit = throw java.io.IOException("file is open")
                }
            deliver("cursor-3")
            engine(streaming = true, placeholder = open).syncOnce()
            nothingSent()
            assertEquals("/a" to 1, db.pendingLocalMarks().single().second.let { PendingLocal.placeOf(it) to PendingLocal.attempts(it) }, "one try in a pass, counted")

            engine().syncOnce()
            nothingSent()
            assertEquals(mapOf("a2" to "a1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    // ---- a new item takes the old name in the same delivery ----

    private val diesAfterAMove
        get() =
            object : PlaceholderManager(root) {
                override fun moveLocal(
                    source: Path,
                    target: Path,
                    replaceExisting: Boolean,
                ) {
                    super.moveLocal(source, target, replaceExisting)
                    throw ProcessDied()
                }
            }

    private enum class DiesAfter { MERGE, MOVE }

    /** A pass that delivers [delta] is killed at both points; the next passes must end with what the [cloud] has, and send nothing. */
    private suspend fun assertOldNameTaken(
        synced: List<CloudItem>,
        delta: List<CloudItem>,
        cloud: Map<String, String>,
        streaming: Boolean = false,
        beforeTheKill: () -> Unit = {},
        kills: List<DiesAfter> = DiesAfter.entries,
        chunkRows: Int? = null,
    ) {
        for (kill in kills) {
            tearDown()
            setUp()
            val what = "streaming=$streaming, killed after the $kill"
            for (item in synced.filter { !it.isFolder }) provider.files[item.path] = item.hash!!.removePrefix("hash-").toByteArray()
            deliver("cursor-1", *synced.toTypedArray())
            engine().syncOnce()
            beforeTheKill()
            provider.files.clear()
            cloud.forEach { (path, content) -> provider.files[path] = content.toByteArray() }
            deliver("cursor-2", *delta.toTypedArray())
            val dying = if (kill == DiesAfter.MERGE) engine(streaming, reporter = diesAfterTheMerge) else engine(streaming, placeholder = diesAfterAMove)
            chunkRows?.let { dying.mirrorMerge.chunkRows = it }
            assertFailsWith<ProcessDied> { dying.syncOnce() }
            engine(streaming).syncOnce()
            deliver("cursor-3")
            repeat(2) { engine(streaming).syncOnce() }

            nothingSent()
            assertEquals(cloud.mapKeys { it.key.drop(1) }.toSortedMap(), tree(), what)
            val ids = delta.associate { it.path to it.id }
            assertEquals(ids, ids.mapValues { (path, _) -> db.getEntry(path)?.remoteId }, "$what: every row names the cloud's item")
            assertEquals(emptyList(), db.pendingLocalMarks().filter { (_, mark) -> PendingLocal.moveFrom(mark) != null }, what)
        }
    }

    private val o get() = listOf(folder("/o", "F"), file("/o/x", "x1", 1, "X"))
    private val oIsN get() = listOf(folder("/n", "F"), file("/n/x", "x1", 1, "X"))
    private val newO get() = listOf(folder("/o", "G"), file("/o/j", "j333", 1, "J"))
    private val bothFolders = mapOf("/n/x" to "x1", "/o/j" to "j333")

    @Test
    fun `a new folder at the old name keeps its own file when the renamed one comes with its children`() =
        runTest { for (streaming in listOf(false, true)) assertOldNameTaken(o, oIsN + newO, bothFolders, streaming) }

    @Test
    fun `a new folder at the old name keeps its own file when the renamed one comes alone`() =
        runTest { for (streaming in listOf(false, true)) assertOldNameTaken(o, listOf(folder("/n", "F")) + newO, bothFolders, streaming) }

    @Test
    fun `a new folder at the old name with a file of the same name crosses no content`() =
        runTest {
            val cloud = mapOf("/n/x" to "x1", "/o/x" to "j333")
            val taken = listOf(folder("/o", "G"), file("/o/x", "j333", 1, "J"))
            assertOldNameTaken(o, oIsN + taken, cloud)
            assertOldNameTaken(o, listOf(folder("/n", "F")) + taken, cloud)
        }

    @Test
    fun `a new file at the old name of a renamed file crosses no content`() =
        runTest {
            val delta = listOf(file("/b", "a1", 1, "A"), file("/a", "j333", 1, "J"))
            assertOldNameTaken(listOf(file("/a", "a1", 1, "A")), delta, mapOf("/a" to "j333", "/b" to "a1"))
        }

    @Test
    fun `a new folder at the old name without a file keeps its own row`() =
        runTest {
            assertOldNameTaken(o, oIsN + folder("/o", "G"), mapOf("/n/x" to "x1"))
            assertOldNameTaken(o, oIsN + folder("/o", "G") + folder("/o/k", "K"), mapOf("/n/x" to "x1"), kills = listOf(DiesAfter.MERGE))
        }

    @Test
    fun `a new item at the old name that an earlier transaction of the merge wrote keeps its file`() =
        runTest { assertOldNameTaken(o, listOf(folder("/n", "F")) + newO, bothFolders, chunkRows = 1) }

    @Test
    fun `a file moved into the new folder at the old name stays there`() =
        runTest {
            val delta = oIsN + newO + file("/o/a", "a1", 1, "A")
            assertOldNameTaken(o + file("/a", "a1", 1, "A"), delta, bothFolders + ("/o/a" to "a1"), kills = listOf(DiesAfter.MERGE))
            val deeper = listOf(folder("/z", "Z"), folder("/z/n", "F")) + newO + file("/o/a", "a1", 1, "A")
            assertOldNameTaken(
                o + file("/a", "a1", 1, "A"), deeper,
                mapOf("/z/n/x" to "x1", "/o/j" to "j333", "/o/a" to "a1"), kills = listOf(DiesAfter.MERGE),
            )
        }

    @Test
    fun `a subfolder renamed inside the renamed folder keeps its files when a new folder takes the old name`() =
        runTest {
            val synced = o + listOf(folder("/o/c", "C"), file("/o/c/w", "w1", 1, "W"))
            val delta = listOf(folder("/n", "F"), folder("/n/d", "C")) + newO
            assertOldNameTaken(synced, delta, bothFolders + ("/n/d/w" to "w1"), kills = listOf(DiesAfter.MERGE))
        }

    @Test
    fun `a child without its content here follows the renamed folder when a new one takes the old name`() =
        runTest {
            assertOldNameTaken(o, listOf(folder("/n", "F")) + newO, bothFolders, beforeTheKill = {
                Files.delete(root.resolve("o/x"))
                db.upsertEntry(db.getEntry("/o/x")!!.copy(isHydrated = false, localMtime = null, localSize = null))
            }, kills = listOf(DiesAfter.MERGE))
        }

    @Test
    fun `a child without its content here follows the renamed folder after two upload-only passes`() =
        runTest {
            deliver("cursor-1", *o.toTypedArray())
            engine().syncOnce()
            Files.delete(root.resolve("o/x"))
            db.upsertEntry(db.getEntry("/o/x")!!.copy(isHydrated = false, localMtime = null, localSize = null))
            provider.files -= "/o/x"
            file("/n/x", "x1", 1, "X")
            deliver("cursor-2", folder("/n", "F"))
            engine(direction = SyncDirection.UPLOAD).syncOnce()
            deliver("cursor-3")
            engine(direction = SyncDirection.UPLOAD).syncOnce()
            engine().syncOnce()

            assertEquals(mapOf("n/x" to "x1"), tree())
            assertEquals("X", db.getEntry("/n/x")?.remoteId)
        }

    @Test
    fun `a new file of the user's in the old folder goes along with it when a new folder takes the old name`() =
        runTest {
            deliver("cursor-1", *o.toTypedArray())
            engine().syncOnce()
            Files.writeString(root.resolve("o/mine"), "mine")
            provider.files -= "/o/x"
            deliver("cursor-2", *(oIsN + newO).toTypedArray())
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            passesWithNothingNew()

            assertEquals(mapOf("n/mine" to "mine", "n/x" to "x1", "o/j" to "j333"), tree())
            assertEquals(listOf("/n/mine"), provider.uploadedPaths.toList())
            assertEquals(emptyList(), provider.deletedPaths + provider.movedPaths)
        }

    @Test
    fun `a new folder that takes the old name in a later delivery keeps its own file`() =
        runTest {
            deliver("cursor-1", *o.toTypedArray())
            engine().syncOnce()
            provider.files -= "/o/x"
            file("/n/x", "x1", 1, "X")
            deliver("cursor-2", folder("/n", "F"))
            assertFailsWith<ProcessDied> { engine(reporter = diesAfterTheMerge).syncOnce() }
            deliver("cursor-3", *newO.toTypedArray())
            passesWithNothingNew()

            nothingSent()
            assertEquals(mapOf("n/x" to "x1", "o/j" to "j333"), tree())
        }

    // ---- a sync root that is there but empty: a disk that is not mounted, or a folder the user emptied ----

    private fun rootEntries(dir: Path) = Files.list(dir).use { it.toList() }

    /** Runs [pass] on an empty root and puts the content back afterwards; what the pass wrote is hidden by the mount again. */
    private suspend fun withoutTheDisk(pass: suspend () -> Unit) {
        val disk = TestScratch.directory("interrupted-pass-disk")
        for (entry in rootEntries(root)) Files.move(entry, disk.resolve(entry.fileName))
        pass()
        for (entry in rootEntries(root)) entry.toFile().deleteRecursively()
        for (entry in rootEntries(disk)) Files.move(entry, root.resolve(entry.fileName))
    }

    private suspend fun downloadOnlyPass() = engine(direction = SyncDirection.DOWNLOAD).syncOnce()

    @Test
    fun `a rename survives a download-only pass on an unmounted disk`() =
        runTest {
            folderRenamedThenKilled()
            // The rows below the folder still name the old path, and the fake finds content by path only.
            file("/o/x", "x1")
            file("/o/y", "y1")
            withoutTheDisk { downloadOnlyPass() }
            passesWithNothingNew()

            nothingSent()
            assertEquals(renamedFolder, tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `a file rename survives a download-only pass that fetches it on an unmounted disk`() =
        runTest {
            fileRenamedThenKilled()
            withoutTheDisk { downloadOnlyPass() }
            passesWithNothingNew()

            nothingSent()
            assertEquals(mapOf("a2" to "a1"), tree())
        }

    @Test
    fun `a rename survives a pass over few rows on an unmounted disk`() =
        runTest {
            folderRenamedThenKilled()
            withoutTheDisk { assertFailsWith<SafeguardTrippedException> { engine().syncOnce() } }
            passesWithNothingNew()

            nothingSent()
            assertEquals(renamedFolder, tree())
        }

    @Test
    fun `a second folder rename that arrives while the disk is not mounted keeps the first name`() =
        runTest {
            folderRenamedThenKilled()
            for (path in listOf("/o/x", "/m/x")) file(path, "x1")
            for (path in listOf("/o/y", "/m/y")) file(path, "y1")
            deliver("cursor-3", folder("/m", "id-/o"))
            withoutTheDisk { downloadOnlyPass() }
            passesWithNothingNew()

            nothingSent()
            assertEquals(mapOf("m/x" to "x1", "m/y" to "y1"), tree())
            assertEquals(emptyList(), db.pendingLocalMarks())
        }

    @Test
    fun `the marks of a sync root the user really emptied go with the next pass that finds content, or with the rows`() =
        runTest {
            for (forceDelete in listOf(false, true)) {
                tearDown()
                setUp()
                fileRenamedThenKilled()
                Files.delete(root.resolve("a"))
                if (forceDelete) engine().syncOnce(forceDelete = true) else downloadOnlyPass()
                deliver("cursor-3")
                passesWithNothingNew()

                assertEquals(emptyList(), db.pendingLocalMarks(), "forceDelete=$forceDelete")
                assertEquals(if (forceDelete) emptyMap() else mapOf("a2" to "a1"), tree(), "forceDelete=$forceDelete")
                assertEquals(if (forceDelete) listOf("/a2") else emptyList(), provider.deletedPaths.toList(), "forceDelete=$forceDelete")
            }
        }
}
