package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.PendingLocal
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1790: a pass one of whose local moves fails. Until the move is done, nothing at or below its two ends is sent, deleted, created or fetched. */
class LocalMoveFailedTest {
    private val a = cloudFile("/a", "a1", "A")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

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
    fun `when the move of a folder with delivered children fails, nothing is sent`() = assertRetried(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")), target = "/n")

    @Test
    fun `when the move of a folder with delivered children keeps failing for some passes, nothing is sent`() =
        assertRetried(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")), target = "/n", times = 4)

    @Test
    fun `a failed move of the folder leaves the item that was moved out for the retry`() =
        assertRetried(listOf(o, ox, cloudFile("/o/y", "y1", "Y")), listOf(o.at("/n"), cloudFile("/n/y", "y1", "Y"), cloudFolder("/m", "M"), ox.at("/m/x")), target = "/n")

    @Test
    fun `when a renamed file cannot move, the new file at its old name waits for it`() = assertRetried(listOf(a), listOf(a.at("/b"), cloudFile("/a", "newer", "N")), target = "/b")

    @Test
    fun `a new file with the content of one that cannot move waits for it, and is not deleted in the cloud`() =
        assertRetried(listOf(a), listOf(a.at("/b"), cloudFile("/a", "a1", "N", 60)), target = "/b", times = 2)

    @Test
    fun `a new empty folder at the name of a folder that cannot move is created once it has moved`() =
        assertRetried(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G")), target = "/n", times = 2)

    @Test
    fun `a folder delivered alone whose move keeps failing takes its rows along`() = runTest {
        withBothGathers {
            sync(listOf(o, ox))
            val after = listOf(o.at("/n"), ox.at("/n/x"))
            hold(after)
            failMovesTo("/n")
            pass(listOf(o.at("/n")))
            quietPasses(3)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(2)
            assertSettled(after)
        }
    }

    @Test
    fun `an item that cannot leave a folder is still known after that folder moved with it`() = runTest {
        withBothGathers {
            sync(listOf(o, ox, a))
            hold(listOf(o, ox.at("/b"), a))
            failMovesTo("/b")
            pass(listOf(ox.at("/b")))
            val after = listOf(o.at("/n"), ox.at("/b"), a)
            hold(after)
            pass(listOf(o.at("/n")))
            quietPasses(2)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a new folder that comes later at the old name of a file that cannot move is created here and never deleted in the cloud`() = runTest {
        for (inside in listOf(emptyList(), listOf(cloudFile("/a/k", "k", "K")))) withBothGathers {
            sync(listOf(a, o, ox))
            failMovesTo("/b")
            pass(listOf(a.at("/b")))
            val new = listOf(cloudFolder("/a", "N")) + inside
            val after = listOf(a.at("/b"), o, ox) + new
            hold(after)
            pass(new)
            quietPasses(2)
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    // ---- what the user does meanwhile ----

    @Test
    fun `a new folder delivered below a folder that cannot move is created once it has moved`() = runTest {
        withBothGathers {
            val moved = listOf(o.at("/n"), ox.at("/n/x"))
            sync(listOf(o, ox))
            hold(moved)
            failMovesTo("/n")
            pass(moved)
            pass(listOf(cloudFolder("/n/g", "G")))
            quietPasses(2)
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(moved + cloudFolder("/n/g", "G"))
        }
    }

    @Test
    fun `an edit and a new file below a folder that cannot move wait, and go up under the new name`() = runTest {
        withBothGathers {
            sync(listOf(o, ox))
            val after = listOf(o.at("/n"), ox.at("/n/x"))
            hold(after)
            failMovesTo("/n")
            pass(after)
            write("/o/x", "my edit")
            write("/o/mine", "mine")
            quietPasses(3)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(2)
            assertSettled(after, sent = listOf("up /n/mine", "up /n/x"), extra = mapOf("/n/mine" to "mine"), contents = mapOf("/n/x" to "my edit"), ids = mapOf("/n/x" to "id-/n/x"))
        }
    }

    @Test
    fun `a folder of the user's at the new name and the renamed one are merged, and a file of the user's is kept beside the renamed one`() = runTest {
        withBothGathers {
            sync(listOf(o, ox))
            val after = listOf(o.at("/n"), ox.at("/n/x"))
            hold(after)
            write("/n/mine", "mine")
            write("/n/x", "my own x")
            pass(after)
            quietPasses(3)
            val copy = "/n/x.conflict-local"
            assertSettled(
                after, sent = sent.map { it.replace(Regex("""conflict-local-\d{8}T\d{6}"""), "conflict-local") }.also { assertEquals(setOf("up /n/mine", "up $copy"), it.toSet()) },
                extra = mapOf("/n/mine" to "mine", copy to "my own x"), ids = mapOf(copy to rows().getValue(copy)),
            )
        }
    }

    // ---- what the cloud does meanwhile ----

    @Test
    fun `a file deleted in the cloud while its move fails is deleted here once it can move, and never sent`() = runTest {
        withBothGathers {
            val q = cloudFile("/q", "q1", "Q")
            sync(listOf(a, q))
            hold(listOf(a.at("/b"), q))
            failMovesTo("/b")
            pass(listOf(a.at("/b"), q))
            hold(listOf(q))
            pass(gone(a.at("/b")))
            quietPasses(3)
            assertEquals(listOf(emptyList(), listOf("/b <- delete\t/a\t#5")), listOf(sent, marks()))
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(listOf(q))
        }
    }

    @Test
    fun `an item below a folder that cannot move is deleted here once the folder has moved`() = runTest {
        withBothGathers {
            val oy = cloudFile("/o/y", "y1", "Y")
            val after = listOf(o.at("/n"), ox.at("/n/x"))
            sync(listOf(o, ox, oy))
            hold(after + oy.at("/n/y"))
            failMovesTo("/n")
            pass(after + oy.at("/n/y"))
            hold(after)
            pass(gone(oy.at("/n/y")))
            quietPasses(3)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a deleted file that comes back before its move could be done keeps its content`() = runTest {
        withBothGathers {
            val q = cloudFile("/q", "q1", "Q")
            val after = listOf(a.at("/b"), q)
            sync(listOf(a, q))
            hold(after)
            failMovesTo("/b")
            pass(after)
            pass(gone(a.at("/b")))
            pass(listOf(a.at("/b")))
            assertEquals("/b <- move\t/a", marks().single().substringBeforeLast("\t#"))
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a new version of a file that cannot move arrives once it can, and an edit of the old one is kept beside it`() = runTest {
        for (edited in listOf(false, true)) withBothGathers {
            sync(listOf(a))
            hold(listOf(a.at("/b")))
            failMovesTo("/b")
            pass(listOf(a.at("/b")))
            if (edited) write("/a", "my edit")
            val newer = cloudFile("/b", "newer", "A", 60)
            hold(listOf(newer))
            pass(listOf(newer))
            quietPasses(2)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(3)
            val copy = "/b.conflict-local"
            if (edited) assertSettled(listOf(newer), sent = listOf("up $copy"), extra = mapOf(copy to "my edit"), ids = mapOf(copy to rows().getValue(copy))) else assertSettled(listOf(newer))
        }
    }

    @Test
    fun `a folder that cannot move and is renamed again in the cloud ends under the last name`() = runTest {
        for (alone in listOf(false, true)) withBothGathers {
            sync(listOf(o, ox))
            hold(listOf(o.at("/n"), ox.at("/n/x")))
            onMove = { _, _, done -> if (!done) throw java.io.IOException("busy") }
            pass(listOf(o.at("/n"), ox.at("/n/x")).filter { !alone || it.isFolder })
            val after = listOf(o.at("/k"), ox.at("/k/x"))
            hold(after)
            pass(after.filter { !alone || it.isFolder })
            quietPasses(2)
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a file moved out of a folder that cannot move arrives while the folder still waits`() = runTest {
        withBothGathers {
            sync(listOf(o, ox))
            hold(listOf(o.at("/n"), ox.at("/n/x")))
            failMovesTo("/n")
            pass(listOf(o.at("/n"), ox.at("/n/x")))
            val after = listOf(o.at("/n"), ox.at("/z"))
            hold(after)
            pass(listOf(ox.at("/z")))
            quietPasses(2)
            assertEquals(emptyList(), sent, state())
            assertEquals("x1", local()["/z"], state())
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a folder around one that cannot move is renamed or deleted in the cloud`() = runTest {
        val p = cloudFolder("/p", "P")
        val others = (1..6).map { cloudFile("/q$it", "q$it", "Q$it") }
        val before = listOf(p, o.at("/p/o"), ox.at("/p/o/x")) + others
        for (renamed in listOf(true, false)) withBothGathers {
            sync(before)
            val moved = listOf(o.at("/p/n"), ox.at("/p/n/x"))
            hold(others + p + moved)
            onMove = { _, _, done -> if (!done) throw java.io.IOException("busy") }
            pass(moved)
            val last = if (renamed) listOf(p.at("/r"), o.at("/r/n"), ox.at("/r/n/x")) else emptyList()
            hold(others + last)
            pass(if (renamed) last.take(1) else gone(*moved.reversed().toTypedArray(), p))
            quietPasses(2)
            assertEquals(emptyList(), sent, "renamed=$renamed ${state()}")
            onMove = { _, _, _ -> }
            quietPasses(4)
            assertSettled(others + last)
        }
    }

    @Test
    fun `a file that takes the name of a deleted folder does not wait for the files in it for ever`() = runTest {
        withBothGathers {
            val others = (1..4).map { cloudFile("/q$it", "q$it", "Q$it") }
            val after = others + a.at("/o")
            sync(others + listOf(a, o, ox))
            hold(after)
            pass(gone(ox, o) + a.at("/o"))
            quietPasses(4)
            assertSettled(after)
        }
    }

    // ---- one-way passes ----

    @Test
    fun `an upload-only pass sends nothing of a move that failed`() = runTest {
        withBothGathers {
            sync(listOf(o, ox))
            val after = listOf(o.at("/n"), ox.at("/n/x"))
            hold(after)
            failMovesTo("/n")
            pass(after)
            write("/o/x", "my edit")
            repeat(3) { pass(emptyList(), direction = SyncDirection.UPLOAD) }
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(2)
            assertSettled(after, sent = listOf("up /n/x"), contents = mapOf("/n/x" to "my edit"), ids = mapOf("/n/x" to "id-/n/x"))
        }
    }

    // ---- a folder that is still to be created here ----

    private suspend fun MoveTestMirror.folderOwed(others: List<CloudItem>) {
        sync(others + o)
        java.nio.file.Files.delete(root.resolve("o"))
        db.upsertEntry(checkNotNull(db.getEntry("/o")).copy(isHydrated = false))
        db.setPendingLocal("/o", PendingLocal.untried(PendingLocal.MKDIR))
    }

    @Test
    fun `a waiting delete keeps in mind that its folder is still to be created here`() = runTest {
        for (back in listOf(true, false)) withBothGathers {
            val moved = listOf(o.at("/n"), ox.at("/n/x"))
            val fresh = cloudFolder("/n/g", "G")
            sync(listOf(o, ox))
            hold(moved)
            failMovesTo("/n")
            pass(moved)
            pass(listOf(fresh))
            assertEquals("/n/g <- mkdir\t#0", marks().filter { "/g" in it }.joinToString(), state())
            pass(gone(fresh))
            assertEquals("/n/g <- delete\tmkdir\t#0", marks().filter { "/g" in it }.joinToString(), state())
            if (back) {
                pass(listOf(fresh))
                assertEquals("/n/g <- mkdir\t#0", marks().filter { "/g" in it }.joinToString(), state())
            }
            onMove = { _, _, _ -> }
            quietPasses(3)
            assertSettled(if (back) moved + fresh else moved)
        }
    }

    @Test
    fun `a folder that is still to be created here and is renamed in the cloud is created under its new name`() = runTest {
        withBothGathers {
            val others = (1..4).map { cloudFile("/q$it", "q$it", "Q$it") }
            folderOwed(others)
            pass(listOf(o.at("/n")), direction = SyncDirection.UPLOAD)
            quietPasses(2)
            assertSettled(others + o.at("/n"))
        }
    }

    // ---- the count ----

    @Test
    fun `a move is never given up - it warns once, and nothing is undone in the cloud`() = runTest {
        for (folder in listOf(false, true)) withBothGathers {
            val before = if (folder) listOf(o, ox) else listOf(a)
            val after = if (folder) listOf(o.at("/n"), ox.at("/n/x")) else listOf(a.at("/b"))
            val warnings = mutableListOf<String>()
            val reporter =
                object : ProgressReporter by ProgressReporter.Silent {
                    override fun onWarning(message: String) {
                        warnings += message
                    }
                }
            sync(before)
            hold(after)
            failMovesTo(after.first().path)
            pass(after)
            repeat(6) { pass(emptyList(), reporter = reporter) }
            assertEquals(emptyList(), warnings, "before the eighth failure")
            repeat(12) { pass(emptyList(), reporter = reporter) }
            assertEquals(1, warnings.size, "$warnings")
            assertEquals(listOf(19), db.unfinishedLocalMoves().map { it.attempts })
            assertEquals(emptyList(), sent, state())
            onMove = { _, _, _ -> }
            quietPasses(2)
            assertSettled(after)
        }
    }

    @Test
    fun `a name that ends like a try count is read as a name`() {
        for (place in listOf("/a\t#3", "/delete\t/x", "/o/x")) {
            for (start in listOf(PendingLocal.MOVE_PREFIX, PendingLocal.DELETE)) {
                val mark = PendingLocal.placedAt(start, place, 1)
                assertEquals(listOf(place, 1, start == PendingLocal.DELETE), listOf(PendingLocal.placeOf(mark), PendingLocal.attempts(mark), PendingLocal.isDelete(mark)), mark)
            }
        }
        for (plain in listOf("delete", "delete\t#0", "delete\t#4")) assertEquals(listOf(null, true), listOf(PendingLocal.placeOf(plain), PendingLocal.isDelete(plain)))
        for (other in listOf("mkdir", "mkdir\t#0")) assertEquals(listOf(null, false), listOf(PendingLocal.placeOf(other), PendingLocal.isDelete(other)))
    }
}
