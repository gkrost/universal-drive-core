package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import java.nio.file.Files
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1846: after a pass dies right after its merge, a second cloud change to the same names must not bring an old empty folder back in the cloud. */
class KilledMergeResurrectFolderTest {
    private fun id(
        path: String,
        version: Long,
        pathIds: Boolean,
    ) = if (pathIds) path else "$path-v$version"

    private val stays = (1..8).map { cloudFile("/stays$it", "s$it", "/stays$it") }

    @Test
    fun `folder created then killed after merge then deleted is not recreated in the cloud`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = true
                    forceDelete = true
                    val t2 = stays + cloudFolder("/a", id("/a", 2, pathIds))
                    sync(stays)
                    hold(t2)
                    passKilledAfterTheMerge(t2)
                    hold(stays)
                    pass(stays)
                    quietPasses(1)
                    assertSettled(stays)
                }
            }
        }

    @Test
    fun `folder with child created then killed after merge then deleted is not recreated in the cloud`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = true
                    forceDelete = true
                    val t2 = stays + listOf(cloudFolder("/a", id("/a", 2, pathIds)), cloudFile("/a/b", "b2", id("/a/b", 2, pathIds), 2))
                    sync(stays)
                    hold(t2)
                    passKilledAfterTheMerge(t2)
                    hold(stays)
                    pass(stays)
                    quietPasses(1)
                    assertSettled(stays)
                }
            }
        }

    @Test
    fun `folder created then killed after merge then replaced by file is not recreated in the cloud`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = true
                    forceDelete = true
                    val t2 = stays + cloudFolder("/a", id("/a", 2, pathIds))
                    val t3 = stays + cloudFile("/a", "file now", id("/a", 3, pathIds), 3)
                    sync(stays)
                    hold(t2)
                    passKilledAfterTheMerge(t2)
                    hold(t3)
                    pass(t3)
                    quietPasses(1)
                    assertSettled(t3)
                }
            }
        }

    @Test
    fun `folder create owed after killed merge is finished by a delta that does not mention the folder`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = false
                    forceDelete = true
                    val folder = cloudFolder("/a", id("/a", 2, pathIds))
                    val other = cloudFile("/other", "unrelated", id("/other", 3, pathIds), 3)
                    val t3 = stays + folder + other
                    sync(stays)
                    hold(stays + folder)
                    passKilledAfterTheMerge(listOf(folder))
                    hold(t3)
                    pass(listOf(other))
                    quietPasses(1)
                    assertSettled(t3)
                }
            }
        }

    @Test
    fun `folder create owed after killed merge is dropped by a delta with only the folder tombstone`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = false
                    forceDelete = true
                    val folder = cloudFolder("/a", id("/a", 2, pathIds))
                    sync(stays)
                    hold(stays + folder)
                    passKilledAfterTheMerge(listOf(folder))
                    hold(stays)
                    pass(gone(folder))
                    quietPasses(1)
                    assertSettled(stays)
                }
            }
        }

    @Test
    fun `locally created folder is still uploaded and user file is kept`() =
        runTest {
            for (pathIds in listOf(true, false)) {
                withBothGathers {
                    listsWhole = true
                    forceDelete = true
                    val t2 = stays + cloudFolder("/a", id("/a", 2, pathIds))
                    sync(stays)
                    hold(t2)
                    passKilledAfterTheMerge(t2)
                    Files.createDirectory(root.resolve("mine"))
                    write("/note.txt", "keep me")
                    hold(stays)
                    pass(stays)
                    assertEquals("keep me", local()["/note.txt"], state())
                    assertEquals(EMPTY_FOLDER, local()["/mine"], state())
                    assertEquals(listOf("mk /mine", "up /note.txt"), sent.sorted(), state())
                    hold(stays + listOf(cloudFolder("/mine", "id-/mine"), cloudFile("/note.txt", "keep me", "id-/note.txt")))
                    quietPasses(1)
                    assertEquals("keep me", local()["/note.txt"], state())
                    assertEquals(EMPTY_FOLDER, local()["/mine"], state())
                    assertEquals(listOf("mk /mine", "up /note.txt"), sent.sorted(), state())
                }
            }
        }

    @Test
    fun `folder created then killed after merge then renamed or replaced is here once, as the cloud has it`() =
        runTest {
            val a = cloudFolder("/a", "A")
            val renamed = listOf(cloudFolder("/z", "A"), cloudFile("/z/b", "b", "AB"))
            for (now in listOf(renamed, renamed + cloudFolder("/a", "A2"), renamed + cloudFile("/a", "file now", "F"), listOf(cloudFolder("/a", "A2")))) {
                withBothGathers {
                    forceDelete = true
                    sync(stays)
                    hold(stays + a)
                    passKilledAfterTheMerge(listOf(a))
                    hold(stays + now)
                    pass(if (now.any { it.id == a.id }) now else gone(a) + now)
                    quietPasses(3)
                    assertSettled(stays + now)
                }
            }
        }

    @Test
    fun `folder that moves out of a new folder while that one is deleted arrives at its new place`() =
        runTest {
            val a = cloudFolder("/a", "A")
            for (whole in listOf(true, false)) {
                withBothGathers {
                    listsWhole = whole
                    forceDelete = true
                    val both = listOf(a, cloudFolder("/a/c", "AC"))
                    val now = cloudFolder("/c", "AC")
                    sync(stays)
                    hold(stays + both)
                    passKilledAfterTheMerge(if (whole) stays + both else both)
                    hold(stays + now)
                    pass(if (whole) stays + now else gone(a) + now)
                    quietPasses(3)
                    assertSettled(stays + now)
                }
            }
        }

    private fun randomTree(
        random: Random,
        version: Long,
        pathIds: Boolean,
    ): List<CloudItem> {
        fun below(
            folder: String,
            depth: Int,
        ): List<CloudItem> =
            listOf("a", "b", "c").flatMap { name ->
                val path = "$folder/$name"
                when (random.nextInt(if (depth < 3) 3 else 2)) {
                    0 -> emptyList()
                    1 -> listOf(cloudFile(path, "$path v$version", id(path, version, pathIds), version))
                    else -> listOf(cloudFolder(path, id(path, version, pathIds))) + below(path, depth + 1)
                }
            }
        return below("", 1)
    }

    @Test
    fun `random trees after killed merge and second change settle without recreating old folders`() =
        runTest(timeout = MANY_PASSES_LIMIT) {
            for (pathIds in listOf(true, false)) {
                for (seed in 1..60) {
                    try {
                        withBothGathers {
                            val random = Random(seed)
                            listsWhole = true
                            forceDelete = true
                            val t1 = stays + randomTree(random, 1, pathIds)
                            val t2 = stays + randomTree(random, 2, pathIds)
                            val t3 = stays + randomTree(random, 3, pathIds)
                            sync(t1)
                            hold(t2)
                            passKilledAfterTheMerge(t2)
                            val marksAfterKill = marks()
                            hold(t3)
                            pass(t3)
                            quietPasses(1)
                            try {
                                assertSettled(t3)
                            } catch (e: AssertionError) {
                                throw AssertionError(
                                    "${e.message}\n  t1=${t1.filter { "stays" !in it.path }.map { (if (it.isFolder) "D:" else "F:") + it.path }}\n  t2=${t2.filter { "stays" !in it.path }.map { (if (it.isFolder) "D:" else "F:") + it.path }}\n  t3=${t3.filter { "stays" !in it.path }.map { (if (it.isFolder) "D:" else "F:") + it.path }}\n  marksAfterKill=$marksAfterKill",
                                    e,
                                )
                            }
                        }
                    } catch (e: AssertionError) {
                        throw AssertionError("pathIds=$pathIds seed=$seed: ${e.message}", e)
                    }
                }
            }
        }
}
