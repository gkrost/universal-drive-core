package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.junit.Assume.assumeTrue
import org.krost.unidrive.CloudItem
import java.nio.file.Files
import java.nio.file.attribute.FileTime
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1823: as [KindChangeFromCloudTest], for a provider whose item id is the path (localfs): the new item has the id of the old one, and every delta is the whole cloud. */
class PathIdKindChangeTest {
    private fun fileAt(
        path: String,
        content: String,
        version: Long = 0,
    ) = cloudFile(path, content, path, version)

    private fun folderAt(path: String) = cloudFolder(path, path)

    private val stays = (1..8).map { fileAt("/stays$it", "s$it") }
    private val folder = listOf(folderAt("/n"), fileAt("/n/x", "x22"))
    private val nested = folder + folderAt("/n/d") + fileAt("/n/d/z", "z333") + folderAt("/n/d/e")
    private val newFile = fileAt("/n", "file now", 9)
    private val file = fileAt("/a", "a1")
    private val newFolder = listOf(folderAt("/a"), fileAt("/a/new", "new"))

    private val warnings = mutableListOf<String>()
    private val reporter = object : ProgressReporter by ProgressReporter.Silent { override fun onWarning(message: String) { warnings += message } }

    private fun scenario(
        before: List<CloudItem>,
        after: List<CloudItem>,
        test: suspend MoveTestMirror.(List<CloudItem>) -> Unit,
    ) = runTest {
        withBothGathers {
            warnings.clear()
            listsWhole = true
            sync(stays + before)
            hold(stays + after)
            test(stays + after)
        }
    }

    private fun MoveTestMirror.at(path: String) = root.resolve(path.drop(1))

    private fun MoveTestMirror.assertCopyKept(
        content: String,
        after: List<CloudItem>,
    ) {
        val copy = "/a.conflict-local"
        assertSettled(after, sent = listOf("up $copy"), extra = mapOf(copy to content))
    }

    // ---- a folder becomes a file ----

    @Test
    fun `a new file takes the place of a deleted folder in the same pass`() {
        for (before in listOf(folder, nested, listOf(folderAt("/n")))) {
            scenario(before, listOf(newFile)) { after ->
                pass(after, reporter = reporter)
                assertSettled(after)
                assertEquals(emptyList(), warnings)
                quietPasses(2)
                assertSettled(after)
                assertEquals("", db.getSyncState(ReplacedFiles.KEY).orEmpty())
            }
        }
    }

    @Test
    fun `an empty new file does so too`() = scenario(folder, listOf(fileAt("/n", "", 9))) { after ->
        pass(after)
        assertSettled(after)
    }

    @Test
    fun `a new file takes the place of a folder whose files the user deleted`() = scenario(folder, listOf(newFile)) { after ->
        Files.delete(at("/n/x"))
        pass(after)
        assertSettled(after)
    }

    @Test
    fun `it takes the place after a kill at every step`() {
        for (killAt in 0..2) {
            scenario(nested, listOf(newFile)) { after ->
                if (killAt == 0) {
                    passKilledAfterTheMerge(after)
                } else {
                    var deletes = 0
                    onDelete = { _, done -> if (done && ++deletes == killAt) throw MoveTestMirror.ProcessDied() }
                    assertTrue(runCatching { pass(after) }.exceptionOrNull() is MoveTestMirror.ProcessDied)
                    onDelete = null
                }
                quietPasses(3)
                assertSettled(after)
            }
        }
    }

    /** Asserts the whole warning: a folder with a record is reported as kept until it is empty, not until it is removed. */
    @Test
    fun `a folder with something of the user's in it is kept, and the file arrives once it is empty`() {
        for (name in listOf("mine", ".hidden", "mine.skip")) {
            scenario(folder, listOf(newFile)) { after ->
                write("/n/$name", "mine")
                pass(after, reporter = reporter, exclude = listOf("*.skip"))
                pass(after, reporter = reporter, exclude = listOf("*.skip"))
                assertEquals("mine", Files.readString(at("/n/$name")), state())
                assertEquals(emptyList(), sent, state())
                assertTrue(
                    warnings.any {
                        it == "/n is a file in the cloud now, but here it is still a folder that is not empty. Nothing in it is synced. The file arrives once the folder is empty, moved away or renamed."
                    },
                    "$warnings",
                )
                Files.delete(at("/n/$name"))
                quietPasses(2)
                assertSettled(after)
            }
        }
    }

    @Test
    fun `an unsent edit in the deleted folder is kept and not sent below the new file`() = scenario(folder, listOf(newFile)) { after ->
        write("/n/x", "my edit")
        pass(after)
        quietPasses(3)
        assertEquals(listOf("my edit"), local().filterKeys { it.startsWith("/n") }.values.toList(), state())
        assertEquals(emptyList(), sent, state())
        assertEquals("file now", cloud["/n"])
    }

    @Test
    fun `a file that arrives in the folder between plan and apply keeps it`() = scenario(folder, listOf(newFile)) { after ->
        val late = object : ProgressReporter by reporter {
            override fun onActionCount(total: Int, preFilterTotal: Int, filterReason: String?) = write("/n/late", "late")
        }
        pass(after, reporter = late)
        assertEquals("late", local()["/n/late"], state())
        quietPasses(2)
        assertEquals("late", local()["/n/late"], state())
        assertEquals(emptyList(), sent, state())
    }

    @Test
    fun `an empty folder that appears between plan and apply is kept, and the warning says that it is empty`() =
        runTest {
            MoveTestMirror(streaming = false).use { mirror ->
                with(mirror) {
                    listsWhole = true
                    sync(stays)
                    hold(stays + newFile)
                    val late = object : ProgressReporter by reporter {
                        override fun onActionCount(total: Int, preFilterTotal: Int, filterReason: String?) { Files.createDirectory(at("/n")) }
                    }
                    pass(stays + newFile, reporter = late)
                    assertEquals(EMPTY_FOLDER, local()["/n"], state())
                    val text = "/n is a file in the cloud now, but here it is still an empty folder that is not known to be the old one. Nothing in it is synced. The file arrives once the folder is removed, moved away or renamed."
                    assertEquals(listOf(text), warnings)
                    quietPasses(2)
                    assertEquals(EMPTY_FOLDER, local()["/n"], state())
                    Files.delete(at("/n"))
                    quietPasses(1)
                    assertSettled(stays + newFile)
                }
            }
        }

    @Test
    fun `a link at the place of the folder is not removed, nor what it leads to`() = scenario(folder, listOf(newFile)) { after ->
        val elsewhere = Files.createDirectory(root.resolveSibling(root.fileName.toString() + "-elsewhere"))
        Files.delete(at("/n/x"))
        Files.delete(at("/n"))
        Files.createSymbolicLink(at("/n"), elsewhere)
        pass(after)
        assertTrue(Files.isSymbolicLink(at("/n")), state())
        assertTrue(Files.isDirectory(elsewhere))
    }

    @Test
    fun `a junction at the place of the folder is not removed, nor what it leads to`() {
        assumeTrue("junctions (mklink /J) exist only on Windows", System.getProperty("os.name").startsWith("Windows"))
        scenario(folder, listOf(newFile)) { after ->
            val elsewhere = Files.createDirectory(root.resolveSibling(root.fileName.toString() + "-elsewhere"))
            Files.delete(at("/n/x"))
            Files.delete(at("/n"))
            val made = ProcessBuilder("cmd", "/c", "mklink", "/J", at("/n").toString(), elsewhere.toString()).redirectErrorStream(true).start()
            val output = made.inputStream.bufferedReader().readText()
            assumeTrue("mklink /J is not available here: $output", made.waitFor() == 0)
            pass(after)
            assertTrue(Files.exists(at("/n"), java.nio.file.LinkOption.NOFOLLOW_LINKS), state())
            assertTrue(Files.isDirectory(elsewhere))
        }
    }

    // ---- a file becomes a folder ----

    @Test
    fun `a new folder takes the place of a deleted file in the same pass, without a conflict copy`() {
        for (into in listOf(newFolder, newFolder.take(1))) {
            for (trash in listOf(true, false)) {
                scenario(listOf(file), into) { after ->
                    trashes = trash
                    pass(after, reporter = reporter)
                    assertSettled(after)
                    assertEquals(emptyList(), warnings)
                    quietPasses(2)
                    assertSettled(after)
                }
            }
        }
    }

    @Test
    fun `it goes as by any other delete of the cloud`() = scenario(listOf(file), newFolder) { after ->
        val deleted = mutableListOf<String>()
        onDelete = { path, done -> if (done) deleted += path }
        pass(after)
        assertEquals(listOf("/a"), deleted)
        assertSettled(after)
    }

    @Test
    fun `it takes the place after a kill too`() {
        for (merged in listOf(true, false)) {
            scenario(listOf(file), newFolder) { after ->
                if (merged) {
                    passKilledAfterTheMerge(after)
                } else {
                    onDelete = { _, done -> if (done) throw MoveTestMirror.ProcessDied() }
                    assertTrue(runCatching { pass(after) }.exceptionOrNull() is MoveTestMirror.ProcessDied)
                    onDelete = null
                }
                quietPasses(3)
                assertSettled(after)
            }
        }
    }

    @Test
    fun `an unsent edit of the deleted file is kept beside the new folder`() = scenario(listOf(file), newFolder) { after ->
        write("/a", "my edit")
        pass(after)
        quietPasses(3)
        assertCopyKept("my edit", after)
    }

    @Test
    fun `an edit between plan and apply is kept beside the new folder`() = scenario(listOf(file), newFolder) { after ->
        val late = object : ProgressReporter by reporter {
            override fun onActionCount(total: Int, preFilterTotal: Int, filterReason: String?) = write("/a", "my edit")
        }
        pass(after, reporter = late)
        quietPasses(3)
        assertCopyKept("my edit", after)
    }

    @Test
    fun `other content with the size and the time of the synced file is kept beside the new folder`() = scenario(listOf(file), newFolder) { after ->
        val time: FileTime = Files.getLastModifiedTime(at("/a"))
        Files.writeString(at("/a"), "b2")
        Files.setLastModifiedTime(at("/a"), time)
        pass(after)
        quietPasses(3)
        assertCopyKept("b2", after)
    }

    // ---- both ----

    @Test
    fun `a pass that only uploads sends and removes nothing, and the next one settles it`() {
        for ((before, into) in listOf(folder to listOf(newFile), listOf(file) to newFolder)) {
            scenario(before, into) { after ->
                val was = local()
                repeat(2) { pass(after, direction = SyncDirection.UPLOAD) }
                assertEquals(was, local(), state())
                assertEquals(emptyList(), sent, state())
                quietPasses(3)
                assertSettled(after)
            }
        }
    }

    @Test
    fun `a dry run changes nothing`() {
        for ((before, into) in listOf(folder to listOf(newFile), listOf(file) to newFolder)) {
            scenario(before, into) { after ->
                val was = state()
                pass(after, dryRun = true)
                assertEquals(was, state())
                assertEquals("", db.getSyncState(ReplacedFiles.KEY).orEmpty())
            }
        }
    }

    @Test
    fun `an incomplete listing leaves what it does not show in the folder, and the next complete one settles it`() = scenario(folder, listOf(newFile)) { after ->
        listsAll = false
        pass(after)
        assertEquals("x22", local()["/n/x"], state())
        assertEquals(emptyList(), sent, state())
        listsAll = true
        quietPasses(2)
        assertSettled(after)
    }

    @Test
    fun `what a pass must not touch stays, with stable ids too, and goes once the rule is gone`() {
        val always = listOf("/a", "/n")
        for (tag in listOf("" to "", "-old" to "-new")) {
            for ((before, into) in listOf(folder.take(1) to listOf(newFile), listOf(file) to newFolder)) {
                scenario(before.map { it.copy(id = it.id + tag.first) }, into.map { it.copy(id = it.id + tag.second) }) { after ->
                    val was = local()
                    repeat(2) { pass(after, exclude = always + always.map { "$it/**" }) }
                    assertEquals(was, local(), state())
                    pass(after, scope = listOf("/stays1"), direction = SyncDirection.DOWNLOAD)
                    assertEquals(was, local(), state())
                    db.setSyncState("effective_scope", "")
                    quietPasses(2)
                    assertSettled(after)
                }
            }
        }
    }

    @Test
    fun `an item that changes its kind back after a kill is as it was`() {
        for ((before, into) in listOf(nested to listOf(newFile), listOf(file) to newFolder)) {
            scenario(before, into) { after ->
                passKilledAfterTheMerge(after)
                hold(stays + before)
                quietPasses(3)
                assertSettled(stays + before)
                assertEquals("", db.getSyncState(ReplacedFiles.KEY).orEmpty())
            }
        }
    }

    @Test
    fun `a new folder that was never made and is a file by the next pass leaves no folder and no mark`() = scenario(emptyList(), folder.take(1)) { after ->
        passKilledAfterTheMerge(after)
        hold(stays + newFile)
        passKilledAfterTheMerge(stays + newFile)
        assertEquals(emptyList(), marks())
        quietPasses(1)
        assertSettled(stays + newFile)
    }

    @Test
    fun `a record of an older build is read, and one with a hash is read back`() =
        MoveTestMirror(streaming = false).use { mirror ->
            mirror.db.setSyncState(ReplacedFiles.KEY, "17\t2\t/old\n0\t-1\t/folder")
            val replaced = ReplacedFiles(mirror.db)
            val row = org.krost.unidrive.sync.model.SyncEntry("/a\tb\nc", null, "id", null, 3, null, 18, 3, isFolder = false, isPinned = false, isHydrated = true, lastSynced = java.time.Instant.EPOCH, localHash = "abc")
            replaced.add(listOf(row to row.path))
            assertEquals(listOf(listOf("/old", 17L, 2L, null), listOf("/folder", 0L, -1L, null), listOf("/a\tb\nc", 18L, 3L, "abc")), replaced.read().map { listOf(it.at, it.mtime, it.size, it.hash) })
        }

    // ---- random trees over few names, so that most of them change their kind ----

    private fun randomTree(
        random: Random,
        version: Long,
    ): List<CloudItem> {
        fun below(
            folder: String,
            depth: Int,
        ): List<CloudItem> =
            listOf("a", "b", "c").flatMap { name ->
                val path = "$folder/$name"
                when (random.nextInt(if (depth < 3) 3 else 2)) {
                    0 -> emptyList()
                    1 -> listOf(fileAt(path, "$path v$version", version))
                    else -> listOf(folderAt(path)) + below(path, depth + 1)
                }
            }
        return below("", 1)
    }

    private fun randomly(test: suspend MoveTestMirror.(Random, List<CloudItem>) -> Unit) =
        runTest(timeout = MANY_PASSES_LIMIT) {
            for (seed in 1..60) {
                try {
                    withBothGathers {
                        val random = Random(seed)
                        listsWhole = true
                        forceDelete = true
                        sync(stays + randomTree(random, 1))
                        test(random, stays + randomTree(random, 2))
                    }
                } catch (e: AssertionError) {
                    throw AssertionError("seed $seed: ${e.message}", e)
                }
            }
        }

    @Test
    fun `any tree becomes any other in one pass, and after a kill`() = randomly { random, after ->
        hold(after)
        if (random.nextBoolean()) passKilledAfterTheMerge(after)
        pass(after)
        assertSettled(after)
    }

    @Test
    fun `whatever becomes of the tree, no unsent edit is lost`() = randomly { random, after ->
        val files = local().filterValues { it != EMPTY_FOLDER }.keys.filter { "stays" !in it }
        val mine = files.filter { random.nextInt(3) == 0 }.associateWith { "mine $it" } + ("/b/c/new".takeIf { files.none { file -> "/b/c/new".startsWith("$file/") } }?.let { mapOf(it to "mine new") }.orEmpty())
        mine.forEach { (path, content) -> write(path, content) }
        hold(after)
        pass(after)
        quietPasses(3)
        assertEquals(emptySet(), mine.values.toSet() - local().values.toSet(), state())
        val here = after.filter { !it.isFolder && it.path !in mine }.filterNot { item -> mine.keys.any { it.startsWith(item.path + "/") } }
        assertEquals(emptyMap(), here.associate { it.path to cloud[it.path] }.filter { (path, _) -> local()[path] != "$path v2" && "stays" !in path }, state())
    }
}
