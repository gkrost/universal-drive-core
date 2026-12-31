package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1794: the gather keeps one item for each path, so a delete is not in its result when a live item has the path. It counts all the same. */
class DeleteUnderTakenPathTest {
    private val stays = (1..6).map { cloudFile("/stays$it", "s$it", "S$it") }
    private val old = cloudFolder("/n", "OLD")
    private val y = cloudFile("/n/y", "y22", "Y")
    private val sub = listOf(cloudFolder("/n/d", "D"), cloudFile("/n/d/z", "z333", "Z"))
    private val new = cloudFolder("/n", "NEW")
    private val w = cloudFile("/n/w", "w", "W")

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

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

    @Test
    fun `the files of a deleted folder go when a new folder has its name and only the folder is told`() {
        for (id in listOf("OLD", "")) follow(listOf(old, y) + sub, listOf(new, w), gone(old.copy(id = id)) + new + w)
    }

    @Test
    fun `they go when the new folder is empty`() = follow(listOf(old, y) + sub, listOf(new), listOf(new) + gone(old))

    @Test
    fun `they go after a kill too`() = follow(listOf(old, y) + sub, listOf(new, w), gone(old) + new + w) { passKilledAfterTheMerge(it) }

    @Test
    fun `they go when the listing is incomplete, because the folder is told`() =
        follow(listOf(old, y) + sub, listOf(new, w), gone(old) + new + w) {
            listsAll = false
            pass(it)
            assertEquals(setOf("/n/w"), local().keys.filter { path -> path.startsWith("/n/") }.toSet(), state())
            listsAll = true
        }

    @Test
    fun `a file moved out of the deleted folder stays`() = follow(listOf(old, y) + sub, listOf(new, y.at("/y")), gone(old) + new + y.at("/y"))

    @Test
    fun `what is in a folder moved out of the deleted folder goes with that one`() =
        follow(listOf(old, y) + sub, listOf(new, cloudFolder("/d", "D"), cloudFile("/d/z", "z333", "Z")), gone(old) + new + cloudFolder("/d", "D"))

    @Test
    fun `a new folder at the name of another proves nothing about the files when no delete is told`() =
        runTest {
            withBothGathers {
                sync(stays + old + y)
                hold(stays + new + y)
                pass(listOf(new))
                quietPasses(2)
                assertSettled(stays + new + y)
            }
        }

    @Test
    fun `an unsent edit of a file in the deleted folder is kept and sent`() =
        runTest {
            withBothGathers {
                sync(stays + old + y)
                write("/n/y", "my edit")
                hold(stays + new + w)
                pass(gone(old) + new + w)
                quietPasses(3)
                assertSettled(stays + new + w, sent = listOf("up /n/y"), extra = mapOf("/n/y" to "my edit"))
            }
        }

    @Test
    fun `an unsent edit and an unsent new file below a subfolder of the deleted folder stay here and are sent`() =
        runTest {
            for ((path, text) in listOf("/n/d/z" to "my edit", "/n/d/mine" to "mine")) withBothGathers {
                sync(stays + old + y + sub)
                write(path, text)
                hold(stays + new + w)
                pass(gone(old) + new + w)
                quietPasses(4)
                assertEquals(text to text, local()[path] to cloud[path], state())
                assertEquals(emptyList(), marks())
                assertEquals(setOf(path, "/n/w"), local().keys.filter { it.startsWith("/n/") }.toSet(), state())
            }
        }

    @Test
    fun `an unsent edit in a deleted folder whose name another took and whose own folder is renamed stays here and is sent`() =
        runTest {
            val o = cloudFolder("/o", "O")
            val s = cloudFolder("/o/s", "S")
            val z = cloudFile("/o/s/z", "z1", "Z")
            val p = cloudFolder("/p", "P")
            withBothGathers {
                sync(stays + o + s + z + p)
                write("/o/s/z", "my edit")
                val after = listOf(p.at("/o"), o.at("/o/s"))
                hold(stays + after)
                pass(gone(z, s) + after)
                quietPasses(4)
                val kept = local().filterValues { it == "my edit" }.keys
                assertEquals(1, kept.size, state())
                assertEquals("my edit", cloud[kept.single()], state())
                assertEquals(emptyList(), marks())
            }
        }

    @Test
    fun `a deleted folder whose path is free is left to the plan, which keeps it for something unsent`() =
        runTest {
            val o = cloudFolder("/o", "O")
            val s = cloudFolder("/o/s", "S")
            val z = cloudFile("/o/s/z", "z1", "Z")
            for ((path, text) in listOf("/o/s/z" to "my edit", "/o/s/mine" to "mine")) withBothGathers {
                sync(stays + o + s + z)
                write(path, text)
                hold(stays + o.at("/n"))
                pass(gone(z, s) + o.at("/n"))
                quietPasses(4)
                assertEquals(1, local().values.count { it == text }, state())
                assertEquals(1, cloud.values.count { it == text }, state())
                assertEquals(emptyList(), marks())
            }
        }

    @Test
    fun `a deleted file goes when another one took its name and its folder is renamed`() {
        val o = cloudFolder("/o", "O")
        val x = cloudFile("/o/x", "x1", "X")
        val p = cloudFolder("/p", "P")
        val q = cloudFile("/p/q", "q22", "Q")
        follow(listOf(o, x, p, q), listOf(o.at("/p"), p.at("/o"), q.at("/o/x")), gone(x) + listOf(o.at("/p"), p.at("/o"), q.at("/o/x")))
    }

    @Test
    fun `such a file stays when the listing names it as unreachable beside its delete`() =
        runTest {
            val o = cloudFolder("/o", "O")
            val x = cloudFile("/o/x", "x1", "X")
            val p = cloudFolder("/p", "P")
            val q = cloudFile("/p/q", "q22", "Q")
            val after = listOf(o.at("/p"), p.at("/o"), q.at("/o/x"))
            withBothGathers {
                sync(stays + o + x + p + q)
                hold(stays + after)
                unreachable = setOf("X")
                pass(gone(x) + after)
                quietPasses(2)
                assertEquals("x1", local()["/p/x"], state())
            }
        }

    @Test
    fun `what the listing names as unreachable in the deleted folder stays, with the folder it is in`() =
        runTest {
            for (held in listOf("Z", "D")) withBothGathers {
                sync(stays + old + y + sub)
                hold(stays + new)
                unreachable = setOf(held)
                pass(gone(old) + new)
                quietPasses(2)
                assertEquals(mapOf("/n/d/z" to "z333"), local().filterKeys { it.startsWith("/n") }, state())
            }
        }
}
