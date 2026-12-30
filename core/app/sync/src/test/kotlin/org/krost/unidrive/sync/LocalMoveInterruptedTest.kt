package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import kotlin.test.Test
import kotlin.test.assertEquals

/** A pass that dies between the local moves of one delta, or one of whose moves fails. */
class LocalMoveInterruptedTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b1", "B")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val n = cloudFolder("/n", "OTHER")
    private val ny = cloudFile("/n/y", "y1", "Y")

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    private val swapped = listOf(b.at("/a"), a.at("/b"))
    private val chained = listOf(a.at("/b"), b.at("/c"))
    private val foldersSwapped = listOf(o.at("/n"), ox.at("/n/x"), n.at("/o"), ny.at("/o/y"))

    /** Kills the pass before and after each rename on disk in turn; the passes after it end as the cloud and send nothing. */
    private fun assertSurvivesAKill(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem> = after,
        redelivered: Boolean = true,
        next: SyncDirection = SyncDirection.BIDIRECTIONAL,
    ) = runTest {
        val failures = mutableListOf<String>()
        for (done in listOf(false, true)) {
            var at = 1
            var killed = true
            while (killed) {
                killed = false
                try {
                    withBothGathers {
                        sync(before)
                        hold(after)
                        var moves = 0
                        onMove = { _, _, isDone -> if (isDone == done && ++moves == at) throw MoveTestMirror.ProcessDied() }
                        try {
                            pass(delta)
                        } catch (_: MoveTestMirror.ProcessDied) {
                            killed = true
                        }
                        onMove = { _, _, _ -> }
                        // The cursor did not move, so a provider delivers the same changes again; without them the marks alone must do.
                        if (redelivered) pass(delta, direction = next)
                        quietPasses(4)
                        assertSettled(after)
                    }
                } catch (e: AssertionError) {
                    failures += "killed ${if (done) "after" else "before"} move $at: ${e.message}"
                }
                at++
            }
        }
        assertEquals("", failures.joinToString("\n"))
    }

    @Test
    fun `a swap of two files survives a pass killed between the moves`() = assertSurvivesAKill(listOf(a, b), swapped)

    @Test
    fun `a swap of two files survives a killed pass whose delta does not come again`() = assertSurvivesAKill(listOf(a, b), swapped, redelivered = false)

    @Test
    fun `a chain of renames survives a pass killed between the moves`() = assertSurvivesAKill(listOf(a, b), chained)

    @Test
    fun `a chain with a new file at the first name survives a pass killed between the moves`() = assertSurvivesAKill(listOf(a, b), chained + cloudFile("/a", "n1", "N"))

    @Test
    fun `a swap of two folders survives a pass killed between the moves`() = assertSurvivesAKill(listOf(o, ox, n, ny), foldersSwapped)

    @Test
    fun `a swap of two folders delivered alone survives a pass killed between the moves`() =
        assertSurvivesAKill(listOf(o, ox, n, ny), foldersSwapped, delta = foldersSwapped.filter { it.isFolder })

    @Test
    fun `a new folder at the old name survives a pass killed between the moves`() =
        assertSurvivesAKill(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G"), cloudFile("/o/x", "f1", "J")))

    @Test
    fun `an item moved out of a renamed folder survives a pass killed between the moves`() =
        assertSurvivesAKill(listOf(o, ox), listOf(o.at("/n"), cloudFolder("/m", "M"), ox.at("/m/x")))

    @Test
    fun `a rename onto a deleted name survives a pass killed between the moves`() {
        val after = listOf(o.at("/n"), ox.at("/n/x"))
        assertSurvivesAKill(listOf(o, ox, n, ny), after, delta = gone(ny, n) + after)
    }

    @Test
    fun `a file renamed onto a deleted name survives a pass killed between the moves`() =
        assertSurvivesAKill(listOf(a, b), listOf(a.at("/b")), delta = gone(b) + a.at("/b"))

    @Test
    fun `an upload-only pass after a killed swap sends nothing, and the next normal pass finishes it`() = assertSurvivesAKill(listOf(a, b), swapped, next = SyncDirection.UPLOAD)

    @Test
    fun `a file renamed and edited in the cloud onto a name whose old file reads the same survives a killed pass`() {
        val edited = cloudFile("/b", "b1", "A")
        assertSurvivesAKill(listOf(a, b), listOf(edited, b.at("/c")))
    }

    /** The moves to [target] fail in the first [times] passes. Nothing is sent because of it, and once they work all is as in the cloud. */
    private fun assertRetried(
        before: List<CloudItem>,
        after: List<CloudItem>,
        target: String,
        times: Int = 1,
    ) = runTest {
        withBothGathers {
            sync(before)
            hold(after)
            failMovesTo(target)
            pass(after)
            quietPasses(times - 1)
            assertEquals(emptyList(), sent, "while the move fails: ${state()}")
            onMove = { _, _, _ -> }
            quietPasses(4)
            assertSettled(after)
        }
    }

    @Test
    fun `when the last move of a chain fails, the others wait for it and nothing is sent`() = assertRetried(listOf(a, b), chained, target = "/c")

    @Test
    fun `when the last move of a chain keeps failing for some passes, nothing is sent`() = assertRetried(listOf(a, b), chained, target = "/c", times = 4)

    @Test
    fun `when a move of a swap fails, nothing is sent`() = assertRetried(listOf(a, b), swapped, target = "/a")

    @Test
    fun `when the move of a folder with delivered children fails, nothing is sent`() = assertRetried(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")), target = "/n")

    @Test
    fun `when the move of a folder with delivered children keeps failing for some passes, nothing is sent`() =
        assertRetried(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")), target = "/n", times = 4)

    @Test
    fun `a failed move of the folder leaves the item that was moved out for the retry`() =
        assertRetried(listOf(o, ox, cloudFile("/o/y", "y1", "Y")), listOf(o.at("/n"), cloudFile("/n/y", "y1", "Y"), cloudFolder("/m", "M"), ox.at("/m/x")), target = "/n")

    @Test
    fun `when a renamed file cannot move, the new file at its old name waits for it`() = assertRetried(listOf(a), listOf(a.at("/b"), cloudFile("/a", "newer", "N")), target = "/b")
}
