package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** UD-360: an item whose name another one took, and that the listing does not show, is deleted here only when it is proven gone. */
class IncompleteListingTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b22", "B")
    private val far = cloudFolder("/far", "FAR")
    private val stays = (1..6).map { cloudFile("/stays$it", "s$it", "S$it") }

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    private val before = stays + far + a + b
    private val after = stays + far + a.at("/far/a") + b.at("/a")
    private val bTakesA = listOf(b.at("/a"))
    private val shown = mapOf("a delta" to bTakesA, "the whole cloud" to stays + far + b.at("/a"))

    /** The contents here, wherever they are. */
    private fun MoveTestMirror.has(content: String) = content in local().values

    private fun assertKept(
        delta: List<CloudItem>,
        before: List<CloudItem> = this.before,
        after: List<CloudItem> = this.after,
        killed: Boolean = false,
        taken: String = "/a",
        arrange: MoveTestMirror.() -> Unit = { listsAll = false },
    ) = runTest {
        withBothGathers {
            sync(before)
            hold(after)
            val deleted = mutableListOf<String>()
            onDelete = { path, done -> if (done) deleted += path }
            arrange()
            if (killed) passKilledAfterTheMerge(delta)
            pass(delta)
            assertEquals(emptyList(), deleted, state())
            assertTrue(has("a1") && has("b22"), state())
            listsAll = true
            unreachable = emptySet()
            pass(after)
            quietPasses(3)
            assertEquals(emptyList(), deleted, state())
            assertEquals(emptyList(), sent.filterNot { it.startsWith("up ") && "conflict-local" in it }, state())
            assertEquals("a1" to "b22", local()["/far/a"] to local()[taken], state())
            assertEquals(emptyList(), marks())
        }
    }

    @Test
    fun `a file that an incomplete listing does not show is not deleted when another one takes its name`() {
        for ((_, delta) in shown) assertKept(delta)
    }

    @Test
    fun `a file that an incomplete listing does not show is not deleted after a kill either`() {
        for ((_, delta) in shown) assertKept(delta, killed = true)
    }

    @Test
    fun `a file that a complete listing names unreachable is not deleted when another one takes its name`() = assertKept(bTakesA) { unreachable = setOf("A") }

    @Test
    fun `a file renamed to a name this computer cannot hold is not deleted when another one takes its name`() =
        runTest {
            withBothGathers {
                sync(before)
                val away = a.at("/bad\uD800")
                hold(stays + far + away + b.at("/a"))
                val deleted = mutableListOf<String>()
                onDelete = { path, done -> if (done) deleted += path }
                pass(listOf(away) + bTakesA)
                quietPasses(2)
                assertEquals(emptyList(), deleted, state())
                assertTrue(has("a1"), state())
            }
        }

    @Test
    fun `a file moved out of the synced part of the cloud is not deleted when another one takes its name`() =
        runTest {
            withBothGathers {
                standing = listOf("/in")
                val inside = cloudFolder("/in", "IN")
                val files = (1..6).map { cloudFile("/in/stays$it", "s$it", "S$it") }
                sync(files + inside + a.at("/in/a") + b.at("/in/b"))
                val outside = a.at("/out/a")
                hold(files + inside + outside + b.at("/in/a"))
                val deleted = mutableListOf<String>()
                onDelete = { path, done -> if (done) deleted += path }
                pass(listOf(cloudFolder("/out", "OUT"), outside, b.at("/in/a")))
                quietPasses(2)
                assertEquals(emptyList(), deleted, state())
                assertTrue(has("a1"), state())
            }
        }

    @Test
    fun `a tombstone in an incomplete listing still deletes the file whose name another one takes`() =
        runTest {
            for (tombstone in listOf(gone(a), gone(a.copy(id = "")))) withBothGathers {
                sync(before)
                hold(stays + far + bTakesA)
                listsAll = false
                pass(tombstone + bTakesA)
                assertSettled(stays + far + bTakesA)
            }
        }

    @Test
    fun `a delete an earlier pass was told of still counts when an incomplete listing gives the name away`() =
        runTest {
            withBothGathers {
                sync(before)
                hold(stays + far + b)
                pass(gone(a), direction = SyncDirection.UPLOAD)
                hold(stays + far + bTakesA)
                listsAll = false
                pass(bTakesA)
                assertSettled(stays + far + bTakesA)
            }
        }

    @Test
    fun `a file of a renamed folder that an incomplete listing does not show is not deleted when another one takes its place there`() {
        val o = cloudFolder("/o", "O")
        val inO = a.at("/o/x")
        assertKept(listOf(o.at("/n"), b.at("/n/x")), stays + far + o + inO + b, stays + far + a.at("/far/a") + o.at("/n") + b.at("/n/x"), taken = "/n/x")
    }

    // ---- a folder ----

    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val n = cloudFolder("/n", "OTHER")
    private val na = a.at("/n/a")
    private val nb = b.at("/n/b")
    private val folders = stays + far + listOf(o, ox, n, na, nb)
    private val oTakesN = listOf(o.at("/n"), ox.at("/n/x"))

    private fun assertFolderKept(
        after: List<CloudItem>,
        hidden: Set<String>,
        killed: Boolean = false,
        arrange: MoveTestMirror.() -> Unit = { listsAll = false },
    ) = runTest {
        val all = stays + far + oTakesN + after
        for (delta in listOf((oTakesN + after).filter { it !in folders }, all)) withBothGathers {
            sync(folders)
            hold(all)
            val deleted = mutableListOf<String>()
            onDelete = { path, done -> if (done) deleted += path }
            arrange()
            val shown = delta.filter { it.id !in hidden }
            if (killed) passKilledAfterTheMerge(shown)
            pass(shown)
            assertEquals(emptyList(), deleted, state())
            assertTrue(has("a1") && has("b22"), state())
            listsAll = true
            unreachable = emptySet()
            pass(all)
            quietPasses(3)
            assertEquals(emptyList(), deleted, state())
            assertSettled(all)
        }
    }

    private val nMoved = listOf(n.at("/far/n"), na.at("/far/n/a"), nb.at("/far/n/b"))

    @Test
    fun `the files of a folder that an incomplete listing does not show are not deleted when another folder takes its name`() = assertFolderKept(nMoved, setOf("OTHER", "A", "B"))

    @Test
    fun `the files of such a folder are not deleted after a kill either`() = assertFolderKept(nMoved, setOf("OTHER", "A", "B"), killed = true)

    @Test
    fun `a file that stays under its path in the folder that took the name is not deleted when an incomplete listing does not show it`() =
        assertFolderKept(listOf(na, nb.at("/far/b")), setOf("A"))

    @Test
    fun `the files of a folder that a complete listing names unreachable are not deleted when another folder takes its name`() =
        assertFolderKept(nMoved, setOf("OTHER", "A", "B")) { unreachable = setOf("OTHER", "A", "B") }

    @Test
    fun `a tombstone of the folder in an incomplete listing still deletes its files when another one takes its name`() =
        runTest {
            withBothGathers {
                sync(folders)
                hold(stays + far + oTakesN)
                listsAll = false
                pass(gone(n) + o.at("/n"))
                assertSettled(stays + far + oTakesN)
            }
        }

    /** [shown] of what the cloud has [now] comes in an incomplete listing, then all of it: every file is still here after the first, and nothing is sent. */
    private fun assertCaughtUp(
        before: List<CloudItem>,
        now: List<CloudItem>,
        shown: List<CloudItem>,
    ) = runTest {
        withBothGathers {
            sync(stays + far + before)
            hold(stays + far + now)
            listsAll = false
            pass(shown)
            pass(shown)
            assertTrue(local().values.containsAll(before.filterNot { it.isFolder }.map { checkNotNull(it.hash).removePrefix("hash-") }), state())
            listsAll = true
            pass(stays + far + now)
            quietPasses(3)
            assertSettled(stays + far + now)
        }
    }

    @Test
    fun `a new file at the name of an emptied folder that an incomplete listing does not show takes the folder's place`() {
        val new = cloudFile("/o", "new", "NEW")
        assertCaughtUp(listOf(o, ox), listOf(o.at("/far/o"), ox.at("/far/o/x"), new), listOf(ox.at("/far/o/x"), new))
    }

    @Test
    fun `a new file at the name such a folder gets when the folder around it is renamed takes its place too`() {
        val p = cloudFolder("/p", "P")
        val new = cloudFile("/n/o", "new", "NEW")
        assertCaughtUp(
            listOf(p, o.at("/p/o"), ox.at("/p/o/x")),
            listOf(p.at("/n"), o.at("/far/o"), ox.at("/n/x"), new),
            listOf(p.at("/n"), ox.at("/n/x"), new),
        )
    }

    @Test
    fun `an item below a file that an incomplete listing does not show as moved waits`() =
        assertCaughtUp(listOf(o, ox, a), listOf(o, a.at("/far/a"), cloudFolder("/a", "NEW"), ox.at("/a/x")), listOf(ox.at("/a/x")))

    @Test
    fun `items that come under the old name of a renamed folder do not follow it when an incomplete listing does not show the folder they are in`() =
        assertCaughtUp(
            listOf(o, ox, a),
            listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "NEW"), a.at("/o/a"), cloudFile("/o/new", "new", "NF"), cloudFolder("/o/d", "ND")),
            listOf(o.at("/n"), a.at("/o/a"), cloudFile("/o/new", "new", "NF"), cloudFolder("/o/d", "ND")),
        )

    @Test
    fun `the files of a folder that moves up to the name of the folder it was in go along when an incomplete listing does not show them`() =
        assertCaughtUp(
            listOf(o, cloudFolder("/o/s", "S"), cloudFile("/o/s/w", "w1", "W")),
            listOf(o.at("/far/o"), cloudFolder("/o", "S"), cloudFile("/o/w", "w1", "W")),
            listOf(cloudFolder("/o", "S")),
        )

    @Test
    fun `a file whose name another one takes is deleted when a complete listing does not hold it`() =
        runTest {
            for ((_, delta) in shown) withBothGathers {
                sync(before)
                hold(stays + far + bTakesA)
                pass(delta)
                quietPasses(1)
                assertSettled(stays + far + bTakesA)
            }
        }

    // ---- complete listings that are silent for another reason ----

    private val s = cloudFolder("/n/s", "SUB")
    private val inS = a.at("/n/s/a")

    /** After [shown] every file of [kept] is still here. */
    private fun assertStillHere(
        before: List<CloudItem>,
        shown: List<CloudItem>,
        kept: String,
        arrange: MoveTestMirror.() -> Unit = {},
    ) = runTest {
        withBothGathers {
            sync(stays + far + before)
            hold(stays + far + shown)
            val deleted = mutableListOf<String>()
            onDelete = { path, done -> if (done) deleted += path }
            arrange()
            pass(shown)
            assertTrue(has(kept), "deleted=$deleted ${state()}")
        }
    }

    @Test
    fun `the files of a renamed folder that a delta names alone stay when both its names are taken`() =
        runTest {
            val od = cloudFolder("/o/d", "D")
            val ody = cloudFile("/o/d/y", "y1", "Y")
            val newO = cloudFolder("/o", "NEW")
            val now = stays + far + listOf(o.at("/n"), ox.at("/n/x"), od.at("/n/d"), ody.at("/n/d/y"), newO)
            for (killed in listOf(false, true)) withBothGathers {
                sync(stays + far + listOf(o, ox, od, ody, n, na))
                hold(now)
                val delta = gone(n) + listOf(o.at("/n"), newO)
                if (killed) passKilledAfterTheMerge(delta)
                pass(delta)
                quietPasses(2)
                assertSettled(now)
            }
        }

    @Test
    fun `what is in a folder that keeps its path stays with it when a delta renames the folder around it`() =
        runTest {
            val od = cloudFolder("/o/d", "D")
            val ody = cloudFile("/o/d/y", "y1", "Y")
            val newO = cloudFolder("/o", "NEW")
            val now = stays + far + listOf(o.at("/n"), ox.at("/n/x"), newO, od, ody)
            withBothGathers {
                sync(stays + far + listOf(o, ox, od, ody))
                hold(now)
                pass(listOf(o.at("/n"), newO, od))
                quietPasses(2)
                assertSettled(now)
            }
        }

    @Test
    fun `a file whose folder an incomplete listing names unreachable is not deleted with the folder around it`() =
        assertStillHere(listOf(o, ox, n, s, inS), gone(n) + o.at("/n"), "a1") {
            listsAll = false
            unreachable = setOf("SUB")
        }

    @Test
    fun `a folder with an unreachable file in it is not deleted when another one takes the name of the folder around it`() =
        assertStillHere(listOf(o, ox, n, s, inS), gone(n) + oTakesN, "a1") { unreachable = setOf("A") }

    @Test
    fun `a file that was deleted and is back at a path that is refused is not deleted here`() = assertStillHere(listOf(a, b), gone(a) + a.at("/x/../q") + bTakesA, "a1")

    @Test
    fun `a file written after a resumed listing began is not deleted when another one takes its name`() =
        assertStillHere(listOf(a, b), stays + far + bTakesA, "a1") {
            db.beginScan(initialMarker = "page 2")
            val began = checkNotNull(db.getActiveScan(java.time.Duration.ofHours(1))).startedAt
            db.upsertEntry(checkNotNull(db.getEntry("/a")).copy(lastSynced = began))
        }
}
