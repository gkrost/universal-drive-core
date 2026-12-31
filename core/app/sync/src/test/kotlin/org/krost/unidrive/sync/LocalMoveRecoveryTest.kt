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
        before: List<CloudItem>,
        after: List<CloudItem>,
        val delta: List<CloudItem> = after,
    ) {
        // Files nothing happens to, or the delete safeguard stops the small tree.
        private val stays = (1..3).map { cloudFile("/stays$it", "s$it", "S$it") }
        val before = before + stays
        val after = after + stays
    }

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
            Case("a file and a folder deleted in a renamed folder", listOf(o, ox, sub, sw), listOf(o.at("/n"), ox.at("/n/x")), gone(sw, sub) + o.at("/n")),
            Case("a file deleted in a renamed folder whose name another one takes", listOf(o, ox, a), listOf(o.at("/n"), a.at("/n/x")), gone(ox) + listOf(o.at("/n"), a.at("/n/x"))),
            Case("a file that takes the name of a deleted one", listOf(a, b), listOf(a.at("/b")), gone(b) + a.at("/b")),
            Case("a file that takes the name of a deleted one that reads the same", listOf(a, cloudFile("/b", "a1", "B")), listOf(a.at("/b")), gone(cloudFile("/b", "a1", "B")) + a.at("/b")),
            Case("a file that takes the name of its deleted folder", listOf(o, ox), listOf(ox.at("/o")), gone(o) + ox.at("/o")),
            Case(
                "a folder delivered alone that takes the name of a deleted one with a file of the same name", listOf(o, ox, n, ny.at("/n/x")), listOf(o.at("/n"), ox.at("/n/x")),
                gone(ny.at("/n/x"), n) + o.at("/n"),
            ),
            Case("a file that keeps its path while the folder around it is another one", listOf(n, ny), listOf(n.at("/z"), cloudFolder("/n", "G"), ny)),
        )

    /** Runs [scenario] for every case and both gathers, and reports all that fail. */
    private fun forEveryCase(
        which: List<Case> = cases,
        scenario: suspend MoveTestMirror.(Case) -> Unit,
    ) = runTest(timeout = MANY_PASSES_LIMIT) {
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
        rowsFollow: Boolean = true,
    ) {
        sync(case.before)
        hold(case.after)
        passKilledAfterTheMerge(case.delta, rowsFollow = rowsFollow) { mirrorMerge.chunkRows = chunk; mirrorMerge.holdMs = 0 }
    }

    /** The cursor did not move, so a provider delivers the same changes again. */
    private suspend fun MoveTestMirror.assertFinished(
        case: Case,
        what: String,
    ) {
        nextPass(case.delta)
        quietPasses(3)
        try {
            assertSettled(case.after)
        } catch (e: AssertionError) {
            throw AssertionError("$what: ${e.message}", e)
        }
    }

    @Test
    fun `after a merge in one transaction or in many the next pass follows every rename`() =
        forEveryCase { case ->
            for (chunk in listOf(1, 2, 1_000)) for (rowsFollow in listOf(true, false)) MoveTestMirror(streaming).use {
                it.start(case, chunk, rowsFollow)
                it.assertFinished(case, "chunk of $chunk, rows follow: $rowsFollow")
            }
        }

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

    /** The same for a pass that nothing went before: it follows the delta itself, deletes included. */
    private fun assertPassSurvivesADeathAtEveryStep(
        which: List<Case> = cases,
        arm: MoveTestMirror.(die: () -> Unit) -> Unit,
    ) =
        forEveryCase(which) { case ->
            var at = 0
            var died = true
            while (died) {
                at++
                MoveTestMirror(streaming).use { mirror ->
                    mirror.sync(case.before)
                    mirror.hold(case.after)
                    var steps = 0
                    mirror.arm { if (++steps == at) throw MoveTestMirror.ProcessDied() }
                    died = runCatching { mirror.pass(case.delta) }.exceptionOrNull().let { if (it == null) false else if (it is MoveTestMirror.ProcessDied) true else throw it }
                    mirror.onMove = { _, _, _ -> }
                    mirror.onDelete = null
                    mirror.db.batchCommitHook = null
                    mirror.assertFinished(case, "died at step $at")
                }
            }
            assertTrue(at > 1, "nothing died")
        }

    @Test
    fun `a pass killed before any of its renames is finished by the next one`() = assertPassSurvivesADeathAtEveryStep { die -> onMove = { _, _, done -> if (!done) die() } }

    @Test
    fun `a pass killed after any of its renames is finished by the next one`() = assertPassSurvivesADeathAtEveryStep { die -> onMove = { _, _, done -> if (done) die() } }

    @Test
    fun `a pass killed after any of its commits is finished by the next one`() = assertPassSurvivesADeathAtEveryStep { die -> db.batchCommitHook = die }

    @Test
    fun `a pass killed before or after any of its deletes is finished by the next one`() = assertPassSurvivesADeathAtEveryStep(cases.filter { case -> "deleted" in case.name && case.before.any { !it.isFolder && it.id !in case.after.map(CloudItem::id) } }) { die -> onDelete = { _, _ -> die() } }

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
                passKilledAfterTheMerge(listOf(o.at("/n")), rowsFollow = false)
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

    // ---- a pass that must not touch some of the moves ----

    private val d = cloudFolder("/d", "D")
    private val e = cloudFolder("/e", "E")

    private val acrossFolders =
        listOf(
            Case("files", listOf(d, e, a.at("/d/a"), b.at("/e/b")), listOf(d, e, a.at("/e/x"), b.at("/d/a"))),
            Case(
                "folders with content", listOf(d, e, o.at("/d/o"), ox.at("/d/o/x"), n.at("/e/n"), ny.at("/e/n/y")),
                listOf(d, e, o.at("/e/z"), ox.at("/e/z/x"), n.at("/d/o"), ny.at("/d/o/y")),
            ),
        )

    /** The recovery dies after its [at]-th rename (0: it never ran), then [partial] runs, which must send nothing. A pass over everything ends as the cloud. */
    private fun assertNothingSentBy(partial: suspend MoveTestMirror.(Case, String) -> Unit) =
        forEveryCase(acrossFolders) { case ->
            for (at in 0..3) {
                MoveTestMirror(streaming).use { mirror ->
                    if (at == 0) mirror.start(case) else mirror.recoveryDiesAt(at, case) { die -> onMove = { _, _, done -> if (done) die() } }
                    val before = "died after rename $at, then ${mirror.state()}"
                    mirror.partial(case, before)
                    assertEquals(emptyList(), mirror.sent, before)
                    // A download-only pass may follow one with a narrower scope.
                    mirror.pass(case.delta, direction = SyncDirection.DOWNLOAD)
                    mirror.pass(emptyList(), direction = SyncDirection.DOWNLOAD)
                    mirror.assertSettled(case.after)
                }
            }
        }

    @Test
    fun `a pass limited to one folder sends nothing of a move that crosses its border`() {
        for (folder in listOf("/d", "/e")) assertNothingSentBy { case, _ -> repeat(2) { pass(case.delta, scope = listOf(folder)) } }
    }

    @Test
    fun `a pass limited to one folder leaves a deleted file outside it alone, whose name another one takes`() =
        runTest {
            withBothGathers {
                val case = Case("", listOf(d, e, a.at("/e/a"), b.at("/e/b")), listOf(d, e, a.at("/e/b")), gone(b.at("/e/b")) + a.at("/e/b"))
                start(case)
                pass(case.delta, scope = listOf("/d"))
                assertEquals(listOf("a1", "b1"), listOf("/e/a", "/e/b").map { local()[it] }, state())
                pass(case.delta, direction = SyncDirection.DOWNLOAD)
                assertSettled(case.after)
            }
        }

    @Test
    fun `a pass whose patterns exclude one end of a move sends nothing of it`() {
        for (pattern in listOf("/d/**", "/e/**")) for (direction in listOf(SyncDirection.BIDIRECTIONAL, SyncDirection.UPLOAD)) {
            assertNothingSentBy { _, _ -> repeat(2) { pass(emptyList(), exclude = listOf(pattern), direction = direction) } }
        }
    }

    @Test
    fun `a dry run after a killed pass changes nothing and shows no upload, delete or rename in the cloud`() {
        for (direction in SyncDirection.entries) assertNothingSentBy { _, before ->
            val shown = mutableListOf<String>()
            val reporter =
                object : ProgressReporter by ProgressReporter.Silent {
                    override fun onActionProgress(
                        index: Int,
                        total: Int,
                        action: String,
                        path: String,
                    ) {
                        shown += "$action $path"
                    }

                    override fun onWarning(message: String) {
                        if (".unidrive-rename-" in message) shown += message
                    }
                }
            val was = state()
            pass(emptyList(), direction = direction, dryRun = true, reporter = reporter)
            assertEquals(emptyList(), shown, "$direction, $before")
            assertEquals(was, state(), "$direction, $before")
        }
    }

    @Test
    fun `a parked file that state db no longer knows is not sent, and is named to the user`() =
        runTest {
            for (known in listOf(true, false)) withBothGathers {
                val case = acrossFolders.first()
                recoveryDiesAt(1, case) { die -> onMove = { _, _, done -> if (done) die() } }
                val parked = local().keys.single(::isParkedPath)
                if (!known) db.getAllEntries().forEach { db.deleteEntry(it.path) }
                val warnings = mutableListOf<String>()
                val reporter =
                    object : ProgressReporter by ProgressReporter.Silent {
                        override fun onWarning(message: String) {
                            if (parked in message) warnings += message
                        }
                    }
                pass(case.delta, scope = if (known) listOf("/d") else emptyList(), reporter = reporter)
                assertEquals(if (known) 0 else 1, warnings.size, "$warnings")
                assertEquals(emptyList(), sent.filter { isParkedPath(it.substringAfter(' ')) })
                assertEquals("a1", local()[parked])
            }
        }

    @Test
    fun `the watcher does not wake a sync for a parking name`() {
        val watcher = LocalWatcher(org.krost.unidrive.testing.TestScratch.directory("parked-watch"), debounceMs = 3_600_000)
        val created = java.nio.file.StandardWatchEventKinds.ENTRY_CREATE
        for (path in listOf("/.unidrive-rename-0123456789abcdef", "/.unidrive-rename-0123456789abcdef/x")) watcher.handleEvent(created, path)
        val parked = watcher.pendingEmitCount()
        watcher.handleEvent(created, "/a")
        val counts = parked to watcher.pendingEmitCount()
        watcher.stop()
        assertEquals(0 to 1, counts)
    }

    @Test
    fun `only the names the engine gives are parking names`() {
        val leaf = ".unidrive-rename-0123456789abcdef"
        for (path in listOf("/$leaf", "/d/$leaf", "/$leaf/x", "/d/$leaf/x/y")) assertTrue(isParkedPath(path), path)
        for (path in listOf("/a.unidrive-rename", "/.unidrive-rename-", "/.unidrive-rename-0123", "/${leaf}0", "/my$leaf", "/$leaf.txt", "/.unidrive-rename-0123456789ABCDEF")) assertTrue(!isParkedPath(path), path)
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
                assertEquals(setOf("a1", "b1", "the user's"), local().values.toSet() - setOf("s1", "s2", "s3"))
                assertEquals(emptyList(), sent, state())
                Files.delete(root.resolve(parking.first().drop(1)))
                quietPasses(3)
                assertEquals(mapOf("/a" to "b1", "/b" to "a1"), local().filterKeys { !it.startsWith("/stays") })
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
                val disk = LocalMoveDisk(PlaceholderManager(root), root, { from, _, move -> moved += from; move() }, { _, _ -> error("kept aside") }, { error("discarded") })
                LocalMoves(LocalMoveRows(db, disk::isPresent), disk, MovePlaces { it }, unfinished).run(LocalMoves.Mode.ALL) { it.remoteId == "B" }
                assertEquals(mapOf("/a" to "a1", "/b" to "b1"), local().toMap())
                assertEquals(PendingLocal.planned("/b"), db.pendingLocalMarkAt(row.path))
                assertTrue(unfinished.waits(SyncAction.DeleteRemote("/b")))
            }
        }
}
