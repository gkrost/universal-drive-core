package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.PendingLocal
import java.io.IOException
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** #1753: what a normal pass does around its local moves: commits, deletes, new items at names that were left, and files of the user's. */
class LocalMovePassTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b11", "B")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val oy = cloudFile("/o/y", "y22", "Y")
    private val stays = (1..3).map { cloudFile("/stays$it", "s$it", "S$it") }

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    private fun follow(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem> = after,
        edit: MoveTestMirror.() -> Unit = {},
        check: suspend MoveTestMirror.(List<CloudItem>) -> Unit = { assertSettled(it) },
    ) = runTest {
        withBothGathers {
            sync(stays + before)
            edit()
            hold(stays + after)
            pass(delta)
            quietPasses(4)
            check(stays + after)
        }
    }

    // ---- commits ----

    @Test
    fun `the places of what was put aside are committed before anything takes a name that was left`() =
        runTest {
            withBothGathers {
                sync(stays + a + b)
                hold(stays + listOf(b.at("/a"), a.at("/b")))
                onMove = { _, to, done -> if (!done && !isParkedPath(to)) throw MoveTestMirror.ProcessDied() }
                assertTrue(runCatching { pass(listOf(b.at("/a"), a.at("/b"))) }.exceptionOrNull() is MoveTestMirror.ProcessDied)
                val places = db.pendingLocalMarks().associate { (row, mark) -> row.path to checkNotNull(PendingLocal.placeOf(mark)) }
                assertEquals(setOf("/a", "/b"), places.keys)
                assertEquals(local().keys.filter(::isParkedPath).toSet(), places.values.toSet(), state())
            }
        }

    @Test
    fun `a pass commits twice more for its moves, and its other rows still go in one commit`() =
        runTest {
            val folders = (1..40).map { cloudFolder("/new$it", "N$it") }
            for ((renamed, commits) in listOf(emptyList<CloudItem>() to 1L, listOf(b.at("/a"), a.at("/b")) to 2L, listOf(a.at("/c")) to 2L)) withBothGathers {
                sync(stays + a + b)
                hold(stays + folders + (renamed.ifEmpty { listOf(a, b) }))
                val before = db.manualBatchCommits
                pass(renamed + folders) { pass1CommitClock = { 0L } }
                assertEquals(commits, db.manualBatchCommits - before, "${renamed.map { it.path }}")
                assertEquals(40, local().keys.count { it.startsWith("/new") })
            }
        }

    // ---- deletes ----

    @Test
    fun `a file deleted in a renamed folder is deleted here too when the cloud names only its old path`() =
        follow(listOf(o, ox, oy), listOf(o.at("/n"), ox.at("/n/x")), listOf(oy.copy(id = "", deleted = true), o.at("/n")))

    @Test
    fun `the files of a subfolder deleted in a renamed folder go with it when the cloud names only the folders`() {
        val inside = listOf(cloudFolder("/o/s", "S"), cloudFile("/o/s/w", "w1", "W"), cloudFolder("/o/s/t", "T"), cloudFile("/o/s/t/v", "v1", "V"))
        follow(listOf(o, ox) + inside, listOf(o.at("/n"), ox.at("/n/x")), gone(inside.first()) + o.at("/n"))
    }

    @Test
    fun `the files of such a subfolder go after a kill too`() = runTest {
        val (s, w) = cloudFolder("/o/s", "S") to cloudFile("/o/s/w", "w1", "W")
        withBothGathers {
            sync(stays + o + ox + s + w)
            val after = stays + o.at("/n") + ox.at("/n/x")
            hold(after)
            passKilledAfterTheMerge(gone(s) + o.at("/n"))
            quietPasses(3)
            assertSettled(after)
        }
    }

    @Test
    fun `a folder made again for an unsent edit is not wanted at a name that a file takes`() {
        val s = cloudFolder("/o/s", "S")
        val w = cloudFile("/o/s/w", "w1", "W")
        follow(listOf(o, s, w, a), listOf(o.at("/a"), a.at("/o")), listOf(a.at("/o"), o.at("/a")) + gone(s, w), edit = { write("/o/s/w", "my edit") }) {
            assertEquals(emptyList(), marks(), state())
            assertEquals("a1" to "my edit", cloud["/o"] to cloud["/a/s/w"], state())
        }
    }

    @Test
    fun `an unsent edit of a file deleted in a renamed folder is kept and sent`() =
        follow(listOf(o, ox, oy), listOf(o.at("/n"), ox.at("/n/x")), gone(oy) + o.at("/n"), edit = { write("/o/y", "my edit") }) { after ->
            assertSettled(after, sent = listOf("up /n/y"), extra = mapOf("/n/y" to "my edit"))
        }

    @Test
    fun `an edit made while the pass runs is kept beside the file the pass deletes in a renamed folder`() =
        runTest {
            withBothGathers {
                sync(stays + o + ox + oy)
                hold(stays + o.at("/n") + ox.at("/n/x"))
                val reporter =
                    object : ProgressReporter by ProgressReporter.Silent {
                        override fun onActionCount(
                            total: Int,
                            preFilterTotal: Int,
                            filterReason: String?,
                        ) = write("/o/y", "typed just now")
                    }
                pass(gone(oy) + o.at("/n"), reporter = reporter)
                quietPasses(3)
                val copy = "/n/y.conflict-local"
                assertSettled(stays + o.at("/n") + ox.at("/n/x"), sent = listOf("up $copy"), extra = mapOf(copy to "typed just now"), ids = mapOf(copy to rows().getValue(copy)))
            }
        }

    @Test
    fun `a file that takes a deleted one's name waits while the old file cannot be deleted, and nothing is sent`() =
        runTest {
            withBothGathers {
                val after = stays + a.at("/b")
                sync(stays + a + b)
                hold(after)
                onDelete = { _, done -> if (!done) throw IOException("busy") }
                pass(gone(b) + a.at("/b"))
                quietPasses(2)
                assertEquals(mapOf("/a" to "a1", "/b" to "b11"), local().filterKeys { !it.startsWith("/stays") }, state())
                assertEquals(emptyList(), sent)
                onDelete = null
                quietPasses(2)
                assertSettled(after)
            }
        }

    @Test
    fun `deletes a pass puts off are not forgotten when their folder was renamed`() =
        runTest {
            val files = (1..12).map { cloudFile("/o/f$it", "f$it", "F$it") }
            val after = stays + o.at("/n") + ox.at("/n/x")
            withBothGathers {
                sync(stays + o + ox + files)
                hold(after)
                reason = SyncReason.WATCH_POLL
                pass(gone(*files.toTypedArray()) + o.at("/n"))
                assertEquals(12, local().keys.count { it.startsWith("/n/f") }, state())
                forceDelete = true
                pass(emptyList())
                quietPasses(1)
                assertSettled(after)
            }
        }

    @Test
    fun `a file takes the name of a folder deleted in a folder that is renamed`() {
        val sub = cloudFolder("/o/s", "S")
        val fresh = cloudFile("/n/s", "file now", "K")
        follow(listOf(o, ox, sub), listOf(o.at("/n"), ox.at("/n/x"), fresh), gone(sub) + listOf(o.at("/n"), fresh))
    }

    @Test
    fun `a folder something moved out of is deleted in the same pass`() =
        runTest {
            withBothGathers {
                val sub = cloudFolder("/o/s", "S")
                val sw = cloudFile("/o/s/w", "w1", "W")
                val after = stays + listOf(ox.at("/x"), sw.at("/w"))
                sync(stays + listOf(o, ox, sub, sw))
                hold(after)
                pass(gone(sub, o) + listOf(ox.at("/x"), sw.at("/w")))
                assertSettled(after)
            }
        }

    @Test
    fun `a file of a deleted subfolder goes although another folder takes the subfolder's name`() {
        val sub = cloudFolder("/o/s", "S")
        val sw = cloudFile("/o/s/w", "w1", "W")
        val t = cloudFolder("/t", "T")
        val tv = cloudFile("/t/v", "v22", "V")
        follow(listOf(o, ox, sub, sw, t, tv), listOf(o.at("/n"), ox.at("/n/x"), t.at("/n/s"), tv.at("/n/s/v")), gone(sw, sub) + listOf(o.at("/n"), t.at("/n/s")))
    }

    @Test
    fun `a file takes the name of one deleted in a folder that swaps its name`() {
        val n = cloudFolder("/n", "OTHER")
        for (g in listOf(n.at("/o"), cloudFolder("/o", "G"))) {
            val before = listOf(o, ox, a) + listOfNotNull(n.takeIf { g.id == it.id })
            val delta = listOf(o.at("/n"), a.at("/n/x"), g)
            follow(before, delta, gone(ox) + delta)
            runTest {
                withBothGathers {
                    sync(stays + before)
                    hold(stays + delta)
                    pass(gone(ox) + delta)
                    assertEquals("A" to "a1", rows()["/n/x"] to local()["/n/x"], "after one pass: ${state()}")
                }
            }
        }
    }

    @Test
    fun `a file the user put at its new name is not taken for the deleted one that read the same`() =
        runTest {
            withBothGathers {
                val twin = cloudFile("/b", "a1", "B")
                sync(stays + a + twin)
                hold(stays + a.at("/b"))
                pass(gone(twin) + a.at("/b"), direction = SyncDirection.UPLOAD)
                Files.move(root.resolve("a"), root.resolve("b"), java.nio.file.StandardCopyOption.REPLACE_EXISTING)
                onDelete = { path, _ -> error("deletes $path") }
                quietPasses(2)
                assertSettled(stays + a.at("/b"))
            }
        }

    @Test
    fun `an upload-only pass says nothing about an item whose name did not change`() =
        runTest {
            withBothGathers {
                val n = cloudFolder("/n", "OTHER")
                val ny = cloudFile("/n/y", "y22", "Y")
                sync(stays + n + ny)
                val after = listOf(n.at("/z"), cloudFolder("/n", "G"), ny)
                hold(stays + after)
                val said = mutableListOf<String>()
                val reporter =
                    object : ProgressReporter by ProgressReporter.Silent {
                        override fun onWarning(message: String) {
                            said += message
                        }
                    }
                pass(after, direction = SyncDirection.UPLOAD, reporter = reporter)
                pass(emptyList(), direction = SyncDirection.UPLOAD, reporter = reporter)
                assertEquals(emptyList(), said.filter { "/n/y" in it })
                quietPasses(3)
                assertSettled(stays + after)
            }
        }

    @Test
    fun `a delete of a file that never arrived takes no other file that is where its folder comes from`() =
        runTest {
            withBothGathers {
                val n = cloudFolder("/n", "OTHER")
                sync(stays + o + ox + n)
                db.upsertEntry(checkNotNull(db.getEntry("/o/x")).copy(path = "/n/w", remoteId = "W", isHydrated = false, localMtime = null, localSize = null))
                val after = stays + o.at("/n") + ox.at("/n/x")
                hold(after)
                db.setPendingLocal("/n/w", PendingLocal.untried(PendingLocal.DELETE)) // as an earlier pass leaves it
                write("/o/w", "mine")
                onDelete = { path, _ -> error("deletes $path") }
                pass(gone(n) + o.at("/n"))
                quietPasses(3)
                assertSettled(after, sent = listOf("up /n/w"), extra = mapOf("/n/w" to "mine"))
            }
        }

    @Test
    fun `an edit in a renamed folder is sent once, from its new place`() =
        runTest {
            withBothGathers {
                sync(stays + o + ox)
                write("/o/x", "my edit")
                hold(stays + o.at("/n") + ox.at("/n/x"))
                pass(listOf(o.at("/n")))
                quietPasses(2)
                assertEquals(listOf("/n/x"), tried)
            }
        }

    @Test
    fun `a subfolder that stays while its folder goes deeper stays with its files`() {
        val n = cloudFolder("/n", "OTHER")
        val inside = listOf(cloudFolder("/n/s", "S"), cloudFile("/n/s/w", "w1", "W"))
        val m = listOf(cloudFolder("/m", "M"), cloudFolder("/m/q", "Q"))
        follow(m + n + inside, m + n.at("/m/q/n") + cloudFolder("/n", "G") + inside, inside + n.at("/m/q/n") + cloudFolder("/n", "G"))
    }

    /** archive#421: a delete that runs first would take the file along; fetched again, it would have lost the edit. */
    @Test
    fun `a file moved out of a folder that is deleted keeps its unsent edit`() {
        val d = cloudFolder("/d", "D")
        follow(listOf(o, ox, d), listOf(d, ox.at("/d/x")), gone(o) + ox.at("/d/x"), edit = { write("/o/x", "my edit") }) {
            assertEquals("my edit" to "my edit", local()["/d/x"] to cloud["/d/x"], state())
        }
    }

    // ---- new items at a name that was left ----

    @Test
    fun `a new empty folder at the name of a renamed file arrives`() = follow(listOf(a), listOf(a.at("/c"), cloudFolder("/a", "G")))

    @Test
    fun `a new file of the same content at the old place of a file whose folder is delivered alone arrives`() {
        val fresh = listOf(cloudFolder("/o", "G"), cloudFile("/o/x", "x1", "J"))
        follow(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")) + fresh, listOf(o.at("/n")) + fresh)
    }

    // ---- files of the user's ----

    @Test
    fun `a file of the user's at the new name of a renamed folder is kept once, and the folder stays where the cloud has it`() {
        for (new in listOf(false, true)) {
            val before = if (new) listOf(a) else listOf(o, ox)
            val after = if (new) listOf(cloudFolder("/n", "G"), a.at("/n/x")) else listOf(o.at("/n"), ox.at("/n/x"))
            follow(before, after, edit = { write("/n", "mine") }) {
                assertSettled(it, sent = listOf("up /n.conflict-local"), extra = mapOf("/n.conflict-local" to "mine"), ids = mapOf("/n.conflict-local" to rows().getValue("/n.conflict-local")))
            }
        }
    }

    @Test
    fun `an edit of a file that the cloud edited too and moved with its folder does not replace the cloud's version`() =
        follow(listOf(o, ox), listOf(o.at("/n"), cloudFile("/n/x", "theirs", "X", 60)), edit = { write("/o/x", "my edit") }) {
            assertEquals("theirs", cloud["/n/x"], state())
            assertEquals(listOf("my edit", "theirs"), local().filterKeys { it.startsWith("/n/x") }.values.sorted())
        }

    @Test
    fun `a file put back with the time and size of one deleted long ago is the user's`() =
        runTest {
            withBothGathers {
                sync(stays + a + b)
                val old = Files.getLastModifiedTime(root.resolve("b"))
                hold(stays + a)
                pass(gone(b))
                write("/b", "b11")
                Files.setLastModifiedTime(root.resolve("b"), old)
                hold(stays + a.at("/b"))
                pass(listOf(a.at("/b")))
                quietPasses(2)
                assertEquals(setOf("a1", "b11"), local().filterKeys { it.startsWith("/b") }.values.toSet(), state())
            }
        }
}
