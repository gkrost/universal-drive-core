package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

/** #1753: another device gives an item a name that this profile leaves out. It cannot be followed until the rule goes, which no pass brings about. */
class LeftOutMoveTest {
    private val a = cloudFile("/a", "a1", "A")
    private val aLeftOut = cloudFile("/a.skip", "a1", "A")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val stays = listOf(cloudFile("/s1", "s1", "S1"), cloudFile("/s2", "s2", "S2"), cloudFile("/s3", "s3", "S3"))
    private val rule = listOf("*.skip", "*.skip/**", "/**/*.skip", "/*.skip/**")
    private val said = mutableListOf<String>()
    private val reporter =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onWarning(message: String) {
                said += message
            }
        }

    private suspend fun MoveTestMirror.renamedOutOfSight(
        before: List<CloudItem> = listOf(a),
        after: List<CloudItem> = listOf(aLeftOut),
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
    ) {
        said.clear()
        sync(stays + before)
        hold(stays + after)
        pass(after, exclude = rule, direction = direction, reporter = reporter)
    }

    private fun MoveTestMirror.listed() = db.unfinishedLocalMoves().map { "${it.from} -> ${it.to} ${if (it.leftOut) "left out" else it.attempts}" }

    @Test
    fun `a file renamed to an excluded name is named to the user once and listed with its reason, and nothing of it is sent`() =
        runTest {
            for (direction in SyncDirection.entries) withBothGathers {
                renamedOutOfSight(direction = direction)
                write("/a", "my edit")
                repeat(3) { pass(emptyList(), exclude = rule, direction = direction, reporter = reporter) }
                assertEquals(1, said.size, "$direction $said")
                assertContains(said.single(), "/a.skip: renamed in the cloud to a name that an exclude pattern or an ignore rule leaves out. It stays here as /a")
                assertEquals(listOf("/a -> /a.skip left out"), listed(), "$direction")
                assertEquals(emptyList(), sent, "$direction")
                assertEquals("my edit", local()["/a"])
            }
        }

    @Test
    fun `a folder renamed to an excluded name is named once, not with each file in it`() =
        runTest {
            withBothGathers {
                renamedOutOfSight(listOf(o, ox), listOf(cloudFolder("/o.skip", "O"), cloudFile("/o.skip/x", "x1", "X")))
                assertEquals(1, said.size, "$said")
                assertEquals(listOf("/o -> /o.skip left out"), listed())
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a second such rename does not bring the first one up again`() =
        runTest {
            withBothGathers {
                renamedOutOfSight()
                val second = cloudFile("/s1.skip", "s1", "S1")
                hold(stays.drop(1) + aLeftOut + second)
                pass(listOf(second), exclude = rule, reporter = reporter)
                assertEquals(listOf("/a.skip", "/s1.skip"), said.map { it.substringBefore(':') })
                assertEquals(2, listed().size)
            }
        }

    @Test
    fun `once the rule is gone the move is done, and an edit made meanwhile is sent`() =
        runTest {
            withBothGathers {
                renamedOutOfSight()
                write("/a", "my edit")
                pass(emptyList(), exclude = rule)
                quietPasses(3)
                assertEquals(emptyList(), listed())
                assertSettled(stays + aLeftOut, sent = listOf("up /a.skip"), contents = mapOf("/a.skip" to "my edit"), ids = mapOf("/a.skip" to "id-/a.skip"))
            }
        }

    @Test
    fun `a file the user deletes here is listed no longer, and the cloud keeps the item while the rule holds`() =
        runTest {
            withBothGathers {
                renamedOutOfSight()
                Files.delete(root.resolve("a"))
                repeat(2) { pass(emptyList(), exclude = rule) }
                assertEquals(emptyList(), listed())
                assertEquals(emptyList(), sent)
                assertEquals("a1", cloud["/a.skip"])
            }
        }

    @Test
    fun `a file the user renames here goes up under that name, and the cloud keeps the item`() =
        runTest {
            withBothGathers {
                renamedOutOfSight()
                Files.move(root.resolve("a"), root.resolve("mine"))
                repeat(2) { pass(emptyList(), exclude = rule) }
                assertEquals(emptyList(), listed())
                assertEquals(listOf("up /mine"), sent)
                assertEquals("a1", cloud["/a.skip"])
            }
        }

    @Test
    fun `a move outside the scope of one run is neither named nor listed`() =
        runTest {
            withBothGathers {
                said.clear()
                val (d, moved) = cloudFolder("/d", "D") to cloudFile("/d/a", "a1", "A")
                sync(stays + d + a)
                hold(stays + d + moved)
                passKilledAfterTheMerge(listOf(moved))
                repeat(2) { pass(emptyList(), scope = listOf("/s1"), reporter = reporter) }
                assertEquals(emptyList<String>() to emptyList(), said to listed())
                assertEquals(emptyList(), sent)
            }
        }
}
