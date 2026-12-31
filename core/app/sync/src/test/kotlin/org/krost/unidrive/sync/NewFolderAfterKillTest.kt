package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.sync.model.PendingLocal
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1795: a new folder is delivered once. The merge writes down that it is still to be created here. */
class NewFolderAfterKillTest {
    private val stays = (1..6).map { cloudFile("/stays$it", "s$it", "S$it") }
    private val new = cloudFolder("/new", "N")
    private val inner = cloudFolder("/new/inner", "I")

    @Test
    fun `a new folder is created by the next pass when the pass died after the merge`() =
        runTest {
            for (again in listOf(emptyList(), listOf(new, inner))) withBothGathers {
                sync(stays)
                hold(stays + new + inner)
                passKilledAfterTheMerge(listOf(new, inner))
                pass(again)
                assertSettled(stays + new + inner)
            }
        }

    @Test
    fun `the same when the merge of a large delta died between two of its transactions`() =
        runTest {
            withBothGathers {
                val folders = (1..6).map { cloudFolder("/new$it", "N$it") }
                sync(stays)
                hold(stays + folders)
                try {
                    pass(folders) {
                        mirrorMerge.chunkRows = 2
                        mirrorMerge.holdMs = 0
                        mirrorMerge.afterCommit = { throw MoveTestMirror.ProcessDied() }
                    }
                } catch (_: MoveTestMirror.ProcessDied) {
                    assertEquals(2, marks().size, state())
                }
                pass(folders)
                assertSettled(stays + folders)
            }
        }

    @Test
    fun `a new folder at the old name of a file that cannot move is still created when the pass died after the merge`() =
        runTest {
            val a = cloudFile("/a", "a1", "A")
            val moved = cloudFile("/b", "a1", "A")
            val folders = listOf(cloudFolder("/a", "N"), cloudFolder("/other", "O"))
            for (rows in listOf(1, 1_000)) withBothGathers {
                sync(stays + a)
                failMovesTo("/b")
                pass(listOf(moved))
                hold(stays + moved + folders)
                passKilledAfterTheMerge(folders) { mirrorMerge.chunkRows = rows }
                quietPasses(1)
                onMove = { _, _, _ -> }
                quietPasses(3)
                assertSettled(stays + moved + folders)
            }
        }

    @Test
    fun `the same for two new folders of one name in a large delta`() =
        runTest {
            withBothGathers {
                sync(stays)
                val twins = listOf(new, cloudFolder("/new", "M"))
                hold(stays + twins)
                passKilledAfterTheMerge(twins) { mirrorMerge.chunkRows = 1 }
                pass(emptyList())
                val folders = db.getAllEntries().filter { it.isFolder }.map { it.path }
                assertEquals(2, folders.size, state())
                assertEquals(folders.toSet(), local().filterValues { it == EMPTY_FOLDER }.keys, state())
            }
        }

    @Test
    fun `a folder that is delivered again keeps the count of its failed tries`() =
        runTest {
            withBothGathers {
                sync(stays)
                hold(stays + new)
                passKilledAfterTheMerge(listOf(new))
                db.setPendingLocal("/new", PendingLocal.withAttempts(PendingLocal.MKDIR, 3))
                passKilledAfterTheMerge(listOf(new))
                assertEquals(listOf("/new <- mkdir\t#3"), marks())
            }
        }

    @Test
    fun `a pass that only uploads leaves the folder to the next one that may create it`() =
        runTest {
            withBothGathers {
                sync(stays)
                hold(stays + new)
                pass(listOf(new), direction = SyncDirection.UPLOAD)
                pass(emptyList())
                assertSettled(stays + new)
            }
        }

    @Test
    fun `a new folder that an exclude pattern leaves out is not owed`() =
        runTest {
            withBothGathers {
                sync(stays)
                hold(stays + new)
                pass(listOf(new), exclude = listOf("new"))
                assertEquals(emptyList(), marks())
            }
        }

    @Test
    fun `a folder that was created and that the user deleted is deleted in the cloud`() =
        runTest {
            withBothGathers {
                sync(stays)
                hold(stays + new)
                pass(listOf(new))
                java.nio.file.Files.delete(root.resolve("new"))
                pass(emptyList())
                assertEquals(listOf("del /new"), sent, state())
            }
        }
}
