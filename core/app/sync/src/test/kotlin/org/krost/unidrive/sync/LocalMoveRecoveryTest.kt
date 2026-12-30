package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.PendingLocal
import org.krost.unidrive.sync.model.SyncAction
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * #1753, #1790: a pass that died after its merge left every row where the cloud has the item and marks where the bytes are. The next pass
 * moves the disk before it scans, and may die as well, anywhere.
 */
class LocalMoveRecoveryTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b1", "B")
    private val c = cloudFile("/c", "c1", "C")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val n = cloudFolder("/n", "OTHER")
    private val ny = cloudFile("/n/y", "y1", "Y")
    private val sub = cloudFolder("/o/s", "S")
    private val sw = cloudFile("/o/s/w", "w1", "W")

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    private class Case(
        val name: String,
        val before: List<CloudItem>,
        val after: List<CloudItem>,
        val delta: List<CloudItem> = after,
    )

    private val foldersSwapped = listOf(o.at("/n"), ox.at("/n/x"), n.at("/o"), ny.at("/o/y"))

    private val cases =
        listOf(
            Case("a swap of files", listOf(a, b), listOf(b.at("/a"), a.at("/b"))),
            Case("a ring of files", listOf(a, b, c), listOf(a.at("/b"), b.at("/c"), c.at("/a"))),
            Case("a chain", listOf(a, b), listOf(a.at("/b"), b.at("/c"))),
            Case("a chain with a new file at the first name", listOf(a, b), listOf(a.at("/b"), b.at("/c"), cloudFile("/a", "n1", "N"))),
            Case("a swap of folders", listOf(o, ox, n, ny), foldersSwapped),
            Case("a swap of folders delivered alone", listOf(o, ox, n, ny), foldersSwapped, foldersSwapped.filter { it.isFolder }),
            Case("a file and a folder that swap names", listOf(a, o, ox), listOf(a.at("/o"), o.at("/a"), ox.at("/a/x"))),
            Case("a folder and its subfolder that trade places", listOf(o, ox, sub, sw), listOf(sub.at("/o"), sw.at("/o/w"), o.at("/o/s"), ox.at("/o/s/x"))),
            Case("a folder delivered alone", listOf(o, ox, sub, sw), listOf(o.at("/n"), ox.at("/n/x"), sub.at("/n/s"), sw.at("/n/s/w")), listOf(o.at("/n"))),
            Case("a new folder at the old name", listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G"), cloudFile("/o/x", "f1", "J"))),
            Case("a new folder at the old name of one delivered alone", listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G"), cloudFile("/o/x", "f1", "J")), listOf(o.at("/n"), cloudFolder("/o", "G"), cloudFile("/o/x", "f1", "J"))),
            Case("a new empty folder at the old name", listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G"))),
            Case("a file moved out of a renamed folder", listOf(o, ox), listOf(o.at("/n"), cloudFolder("/m", "M"), ox.at("/m/x"))),
            Case("a file that takes the name of one moved out of a renamed folder", listOf(o, ox, a), listOf(o.at("/n"), ox.at("/z"), a.at("/n/x"))),
            Case("a renamed folder and its renamed subfolder", listOf(o, ox, sub, sw), listOf(o.at("/n"), ox.at("/n/x"), sub.at("/n/t"), sw.at("/n/t/w"))),
            Case(
                "a renamed folder and its renamed subfolder, both delivered alone", listOf(o, ox, sub, sw), listOf(o.at("/n"), ox.at("/n/x"), sub.at("/n/t"), sw.at("/n/t/w")),
                listOf(sub.at("/n/t"), o.at("/n")),
            ),
            Case("a folder that takes the name of a deleted one", listOf(o, ox, n, ny), listOf(o.at("/n"), ox.at("/n/x")), gone(ny, n) + listOf(o.at("/n"), ox.at("/n/x"))),
            Case(
                "a folder that takes the name of a deleted one something moved out of", listOf(o, ox, n, ny.at("/n/x")), listOf(o.at("/n"), ox.at("/n/x"), ny.at("/z")),
                gone(n) + listOf(o.at("/n"), ox.at("/n/x"), ny.at("/z")),
            ),
        )

    /** Runs [scenario] for every case and both gathers, and reports all that fail. */
    private fun forEveryCase(
        which: List<Case> = cases,
        scenario: suspend MoveTestMirror.(Case) -> Unit,
    ) = runTest {
        val failures = mutableListOf<String>()
        for (case in which) {
            try {
                withBothGathers { scenario(case) }
            } catch (e: AssertionError) {
                failures += "${case.name}: ${e.message}"
            }
        }
        assertEquals("", failures.joinToString("\n"))
    }

    private suspend fun MoveTestMirror.start(
        case: Case,
        chunk: Int = MirrorMerge.CHUNK_ROWS,
    ) {
        sync(case.before)
        hold(case.after)
        passKilledAfterTheMerge(case.delta) { mirrorMerge.chunkRows = chunk; mirrorMerge.holdMs = 0 }
    }

    /** The cursor did not move, so a provider delivers the same changes again. */
    private suspend fun MoveTestMirror.assertFinished(
        case: Case,
        what: String,
    ) {
        pass(case.delta)
        quietPasses(3)
        try {
            assertSettled(case.after)
        } catch (e: AssertionError) {
            throw AssertionError("$what: ${e.message}", e)
        }
    }

    @Test
    fun `after a merge in one transaction or in many the next pass follows every rename`() =
        forEveryCase { case -> for (chunk in listOf(1, 2, 1_000)) MoveTestMirror(streaming).use { it.start(case, chunk); it.assertFinished(case, "chunk of $chunk") } }

    @Test
    fun `the moves alone put everything in its place, without a second delivery`() =
        forEveryCase(cases.filter { case -> case.delta.none { it.deleted } }) { case ->
            start(case)
            quietPasses(4)
            assertSettled(case.after)
        }

    /** Kills the recovery at its [at]-th step; false when it has fewer. */
    private suspend fun MoveTestMirror.recoveryDiesAt(
        at: Int,
        case: Case,
        arm: MoveTestMirror.(die: () -> Unit) -> Unit,
    ): Boolean {
        start(case)
        var steps = 0
        var died = false
        arm { if (++steps == at) throw MoveTestMirror.ProcessDied() }
        try {
            pass(case.delta)
        } catch (_: MoveTestMirror.ProcessDied) {
            died = true
        }
        onMove = { _, _, _ -> }
        db.batchCommitHook = null
        return died
    }

    private fun assertSurvivesADeathAtEveryStep(arm: MoveTestMirror.(die: () -> Unit) -> Unit) =
        forEveryCase { case ->
            var at = 0
            var died = true
            while (died) {
                at++
                MoveTestMirror(streaming).use { mirror ->
                    died = mirror.recoveryDiesAt(at, case, arm)
                    mirror.assertFinished(case, "died at step $at")
                }
            }
            assertTrue(at > 1, "nothing died")
        }

    @Test
    fun `a recovery killed before any of its renames is finished by the next pass`() = assertSurvivesADeathAtEveryStep { die -> onMove = { _, _, done -> if (!done) die() } }

    @Test
    fun `a recovery killed after any of its renames is finished by the next pass`() = assertSurvivesADeathAtEveryStep { die -> onMove = { _, _, done -> if (done) die() } }

    @Test
    fun `a recovery killed after any of its commits is finished by the next pass`() = assertSurvivesADeathAtEveryStep { die -> db.batchCommitHook = die }

    // ---- power loss ----

    private class Rename(
        val from: Path,
        val to: Path,
        val waiting: MutableSet<Path>,
    )

    /** What a power loss does: a rename whose two folders were not forced since is undone, a commit is not. */
    private class Power(
        private val root: Path,
    ) {
        private val renames = mutableListOf<Rename>()

        fun renamed(
            from: Path,
            to: Path,
        ) {
            renames += Rename(from, to, mutableSetOf(from.parent, to.parent))
        }

        fun forced(folder: Path) {
            for (rename in renames) rename.waiting.removeAll { it == folder || (!Files.exists(it) && it.startsWith(folder)) }
        }

        fun fails() {
            for (rename in renames.asReversed()) if (rename.waiting.isNotEmpty() && Files.exists(rename.to)) {
                Files.createDirectories(rename.from.parent)
                Files.move(rename.to, rename.from)
            }
            renames.clear()
        }

        fun at(path: String): Path = root.resolve(path.drop(1))
    }

    @Test
    fun `a power loss after any commit of the recovery leaves no mark that names nothing`() =
        forEveryCase { case ->
            for (at in 1..4) {
                MoveTestMirror(streaming).use { mirror ->
                    mirror.start(case)
                    val power = Power(mirror.root)
                    var commits = 0
                    mirror.onMove = { from, to, done -> if (done) power.renamed(power.at(from), power.at(to)) }
                    mirror.db.batchCommitHook = { if (++commits == at) throw MoveTestMirror.ProcessDied() }
                    val died = runCatching { mirror.pass(case.delta) { localMoves.disk.force = power::forced } }.exceptionOrNull() is MoveTestMirror.ProcessDied
                    mirror.onMove = { _, _, _ -> }
                    mirror.db.batchCommitHook = null
                    if (died) power.fails()
                    mirror.assertFinished(case, "power loss after commit $at")
                }
            }
        }

    // ---- the rows of a big folder ----

    @Test
    fun `the rows of a folder delivered alone follow it in steps, and a pass killed between two is finished`() =
        runTest {
            val files = (1..7).map { cloudFile("/o/f$it", "f$it", "F$it") }
            val after = listOf(o.at("/n")) + files.map { it.at("/n/" + it.name) }
            for (at in 1..4) withBothGathers {
                sync(listOf(o) + files)
                hold(after)
                passKilledAfterTheMerge(listOf(o.at("/n")))
                var steps = 0
                val halfway = runCatching {
                    pass(listOf(o.at("/n"))) {
                        localMoves.rows.stepRows = 2
                        localMoves.rows.holdMs = 0
                        localMoves.rows.afterStep = { if (++steps == at) throw MoveTestMirror.ProcessDied() }
                    }
                }.exceptionOrNull()
                assertTrue(halfway is MoveTestMirror.ProcessDied)
                assertEquals(7 - minOf(7, 2 * at), db.getEntriesByPrefix("/o/").size)
                pass(listOf(o.at("/n")))
                quietPasses(2)
                assertSettled(after)
            }
        }

    @Test
    fun `the rows of a folder follow it when another folder takes its old name during upload-only passes`() =
        runTest {
            for (chunk in listOf(1, 1_000)) withBothGathers {
                sync(listOf(o, ox, a))
                val delivered = listOf(o.at("/n"), ox.at("/n/x"), a)
                hold(delivered)
                passKilledAfterTheMerge(listOf(o.at("/n")))
                val newer = listOf(cloudFolder("/o", "G"), cloudFile("/o/j", "j1", "J"))
                hold(delivered + newer)
                passKilledAfterTheMerge(newer, SyncDirection.UPLOAD) { mirrorMerge.chunkRows = chunk; mirrorMerge.holdMs = 0 }
                pass(newer)
                quietPasses(3)
                assertSettled(delivered + newer)
            }
        }

    // ---- names that are taken ----

    @Test
    fun `a file of the user's at a parking name stays, and the move waits for it`() =
        runTest {
            withBothGathers {
                val case = cases.first()
                start(case)
                val parking = mutableListOf<String>()
                onMove = { _, to, done -> if (!done && "/.unidrive-rename-" in to) { parking += to; throw java.io.IOException("not yet") } }
                pass(case.delta)
                onMove = { _, _, _ -> }
                write(parking.first(), "the user's")
                quietPasses(2)
                assertEquals("the user's", local()[parking.first()])
                assertEquals(setOf("a1", "b1", "the user's"), local().values.toSet())
                assertEquals(emptyList(), sent.filterNot { parking.first() in it }, state())
                Files.delete(root.resolve(parking.first().drop(1)))
                quietPasses(3)
                assertEquals(mapOf("/a" to "b1", "/b" to "a1"), local().toMap())
            }
        }

    @Test
    fun `an item outside this pass's patterns is never moved, and nothing takes its place`() =
        runTest {
            withBothGathers {
                sync(listOf(a, b))
                hold(cases.first().after)
                passKilledAfterTheMerge(cases.first().delta)
                val row = checkNotNull(db.getEntryByRemoteId("B"))
                val moved = mutableListOf<String>()
                onMove = { from, _, _ -> moved += from }
                val unfinished = UnfinishedMoves(db, { it }, 8) {}
                val disk = LocalMoveDisk(PlaceholderManager(root), root, { from, _, move -> moved += from; move() }, { _, _ -> error("kept aside") })
                LocalMoves(LocalMoveRows(db, disk::isPresent), disk, MovePlaces { it }, unfinished).run(LocalMoves.Mode.ALL) { it.remoteId == "B" }
                assertEquals(mapOf("/a" to "a1", "/b" to "b1"), local().toMap())
                assertEquals(PendingLocal.planned("/b"), db.pendingLocalMarkAt(row.path))
                assertTrue(unfinished.waits(SyncAction.DeleteRemote("/b")))
            }
        }
}
