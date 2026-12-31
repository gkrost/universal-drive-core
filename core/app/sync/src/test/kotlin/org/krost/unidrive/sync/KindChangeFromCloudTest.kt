package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1793: an item is deleted in the cloud and one of the other kind gets its name. No rename is involved. */
class KindChangeFromCloudTest {
    private val stays = (1..6).map { cloudFile("/stays$it", "s$it", "S$it") }
    private val folder = cloudFolder("/n", "OLD")
    private val y = cloudFile("/n/y", "y22", "Y")
    private val sub = listOf(cloudFolder("/n/d", "D"), cloudFile("/n/d/z", "z333", "Z"))
    private val newFile = cloudFile("/n", "file now", "F")
    private val file = cloudFile("/a", "a1", "A")
    private val newFolder = cloudFolder("/a", "G")
    private val inNewFolder = cloudFile("/a/j", "jj", "J")

    private fun follow(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem>,
        first: suspend MoveTestMirror.(List<CloudItem>) -> Unit = { pass(it) },
    ) = runTest {
        withBothGathers {
            sync(stays + before)
            hold(stays + after)
            first(delta)
            quietPasses(3)
            assertSettled(stays + after)
        }
    }

    // ---- a folder becomes a file ----

    @Test
    fun `a new file takes the place of a deleted folder`() {
        val all = listOf(folder, y) + sub
        for (deletes in listOf(gone(*all.toTypedArray()), gone(folder), emptyList())) follow(all, listOf(newFile), deletes + newFile)
        follow(listOf(folder), listOf(newFile), listOf(newFile) + gone(folder))
    }

    @Test
    fun `it does so in the same pass`() =
        runTest {
            withBothGathers {
                sync(stays + folder + y)
                hold(stays + newFile)
                pass(gone(folder) + newFile)
                assertSettled(stays + newFile)
            }
        }

    @Test
    fun `it does so after a kill too`() = follow(listOf(folder, y) + sub, listOf(newFile), gone(folder) + newFile) { passKilledAfterTheMerge(it) }

    @Test
    fun `a pass that only uploads sends nothing of it, and the next one settles it`() =
        follow(listOf(folder, y), listOf(newFile), gone(folder) + newFile) {
            pass(it, direction = SyncDirection.UPLOAD)
            pass(emptyList(), direction = SyncDirection.UPLOAD)
            assertEquals(emptyList(), sent, state())
        }

    @Test
    fun `a folder with files the cloud never had is kept, nothing in it is sent, and it is named to the user once`() =
        runTest {
            withBothGathers {
                sync(stays + folder + y)
                write("/n/mine", "mine")
                hold(stays + newFile)
                val warnings = mutableListOf<String>()
                val reporter = object : ProgressReporter by ProgressReporter.Silent { override fun onWarning(message: String) { warnings += message } }
                lateinit var daemon: SyncEngine
                pass(gone(folder) + newFile, reporter = reporter) { daemon = this }
                daemon.syncOnce(reason = SyncReason.MANUAL)
                quietPasses(3)
                assertEquals("mine", local()["/n/mine"], state())
                assertEquals(emptyList(), sent, state())
                assertEquals(1, warnings.count { it.startsWith("/n is a file in the cloud now") }, "$warnings")
                Files.move(root.resolve("n/mine"), root.resolve("mine"))
                quietPasses(2)
                assertSettled(stays + newFile, sent = listOf("up /mine"), extra = mapOf("/mine" to "mine"))
            }
        }

    @Test
    fun `the file arrives when the user renames such a folder`() =
        runTest {
            withBothGathers {
                sync(stays + folder + y)
                write("/n/mine", "mine")
                hold(stays + newFile)
                pass(gone(folder) + newFile)
                Files.move(root.resolve("n"), root.resolve("k"))
                quietPasses(2)
                assertSettled(stays + newFile, sent = listOf("up /k/mine", "mk /k"), extra = mapOf("/k/mine" to "mine"), ids = mapOf("/k" to "id-/k"))
            }
        }

    @Test
    fun `when the new file is deleted too, such a folder is the user's like any other`() =
        runTest {
            withBothGathers {
                sync(stays + folder + y)
                write("/n/mine", "mine")
                hold(stays + newFile)
                pass(gone(folder) + newFile)
                hold(stays)
                pass(gone(newFile))
                quietPasses(3)
                val mine = "/n/mine"
                assertSettled(stays, sent = listOf("mk /n", "up $mine"), extra = mapOf(mine to "mine"), ids = mapOf("/n" to "id-/n"))
                assertEquals("", db.getSyncState(ReplacedFiles.KEY).orEmpty(), "nothing speaks for the old folder any more")
                Files.delete(root.resolve("n/mine"))
                quietPasses(2)
                assertEquals(EMPTY_FOLDER, local()["/n"], state())
            }
        }

    @Test
    fun `an unsent edit in the deleted folder is kept there and not sent below the new file`() =
        runTest {
            withBothGathers {
                sync(stays + folder + y + sub)
                write("/n/d/z", "my edit")
                hold(stays + newFile)
                pass(gone(folder) + newFile)
                quietPasses(4)
                assertEquals(listOf("my edit"), local().filterKeys { it.startsWith("/n") }.values.toList(), state())
                assertEquals(emptyList(), sent, state())
                assertEquals("file now", cloud["/n"])
            }
        }

    // ---- a file becomes a folder ----

    @Test
    fun `a new folder takes the place of a deleted file, without a conflict copy`() {
        for (deletes in listOf(gone(file), emptyList())) {
            follow(listOf(file), listOf(newFolder), deletes + newFolder)
            follow(listOf(file), listOf(newFolder, inNewFolder), listOf(newFolder, inNewFolder) + deletes)
        }
    }

    @Test
    fun `when the user deletes the new folder, it is deleted in the cloud`() =
        runTest {
            withBothGathers {
                sync(stays + file)
                hold(stays + newFolder)
                pass(gone(file) + newFolder)
                Files.delete(root.resolve("a"))
                pass(emptyList())
                assertEquals(listOf("del /a"), sent, state())
            }
        }

    @Test
    fun `it takes the place after a kill too`() = follow(listOf(file), listOf(newFolder, inNewFolder), gone(file) + newFolder + inNewFolder) { passKilledAfterTheMerge(it) }

    @Test
    fun `a pass that only uploads does not send the old file over the folder, and the next one settles it`() =
        follow(listOf(file), listOf(newFolder), gone(file) + newFolder) {
            pass(it, direction = SyncDirection.UPLOAD)
            pass(emptyList(), direction = SyncDirection.UPLOAD)
            assertEquals(emptyList(), sent, state())
        }

    @Test
    fun `an unsent edit of the deleted file is kept beside the new folder`() =
        runTest {
            withBothGathers {
                sync(stays + file)
                write("/a", "my edit")
                hold(stays + newFolder)
                pass(gone(file) + newFolder)
                quietPasses(3)
                val copy = "/a.conflict-local"
                assertSettled(stays + newFolder, sent = listOf("up $copy"), extra = mapOf(copy to "my edit"))
            }
        }

    // ---- an incomplete listing proves nothing (#1812) ----

    @Test
    fun `a file that an incomplete listing does not show is kept beside a new folder at its name`() =
        runTest {
            withBothGathers {
                val after = stays + newFolder + cloudFile("/z", "a1", "A")
                sync(stays + file)
                hold(after)
                listsAll = false
                pass(listOf(newFolder))
                assertEquals(listOf("a1"), local().filterKeys { it.startsWith("/a") }.values.filter { it != EMPTY_FOLDER }, state())
                listsAll = true
                pass(after)
                quietPasses(2)
                val copy = "/a.conflict-local"
                assertSettled(after, sent = listOf("up $copy"), extra = mapOf(copy to "a1"))
            }
        }

    @Test
    fun `a folder that an incomplete listing does not show keeps its files, and a new file at its name waits`() =
        runTest {
            withBothGathers {
                val after = stays + newFile + cloudFolder("/z", "OLD") + cloudFile("/z/y", "y22", "Y")
                sync(stays + folder + y)
                hold(after)
                listsAll = false
                pass(listOf(newFile))
                pass(listOf(newFile))
                assertEquals("y22", local()["/n/y"], state())
                listsAll = true
                pass(after)
                quietPasses(2)
                assertSettled(after)
            }
        }

    @Test
    fun `what an incomplete listing shows below a file waits, and the file is not deleted in the cloud`() =
        runTest {
            withBothGathers {
                val after = stays + newFolder + inNewFolder + cloudFile("/z", "a1", "A")
                sync(stays + file)
                hold(after)
                listsAll = false
                pass(listOf(inNewFolder))
                pass(listOf(inNewFolder))
                assertEquals("a1", local()["/a"], state())
                listsAll = true
                pass(after)
                quietPasses(2)
                assertSettled(after)
            }
        }
}
