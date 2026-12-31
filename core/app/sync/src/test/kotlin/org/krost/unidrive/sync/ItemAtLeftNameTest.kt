package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import kotlin.test.Test
import kotlin.test.assertEquals

/** #1766, #1778: a path whose row is one item and whose delivered item is another. The delivered one is planned as if nothing had been there, in the same pass. */
class ItemAtLeftNameTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b11", "B")
    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val n = cloudFolder("/n", "OTHER")
    private val ny = cloudFile("/n/y", "y22", "Y")
    private val nz = cloudFile("/n/z", "z333", "Z")
    private val stays = (1..4).map { cloudFile("/stays$it", "s$it", "S$it") }

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    /** The one pass that is delivered the [delta] ends with everything here. */
    private fun assertThereAtOnce(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem> = after,
    ) = runTest {
        withBothGathers {
            sync(stays + before)
            hold(stays + after)
            pass(delta)
            assertSettled(stays + after)
            quietPasses(2)
            assertSettled(stays + after)
        }
    }

    @Test
    fun `a new file that reads the same as the one that left arrives in the same pass`() {
        for (version in listOf(0L, 60L)) assertThereAtOnce(listOf(a), listOf(a.at("/b"), cloudFile("/a", "a1", "N", version)))
    }

    @Test
    fun `a new empty folder arrives in the same pass, whatever left its name`() {
        assertThereAtOnce(listOf(a), listOf(a.at("/c"), cloudFolder("/a", "G")))
        assertThereAtOnce(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G")))
    }

    @Test
    fun `a file renamed and edited onto a name that was left has its content after the same pass`() =
        assertThereAtOnce(listOf(a, b), listOf(b.at("/c"), cloudFile("/b", "b11", "A", 60)))

    @Test
    fun `a new file at the name of a file with an unsent edit arrives in the same pass`() =
        runTest {
            withBothGathers {
                sync(stays + a)
                write("/a", "my edit")
                hold(stays + a.at("/b") + cloudFile("/a", "newer", "N"))
                pass(listOf(a.at("/b"), cloudFile("/a", "newer", "N")))
                assertEquals("newer" to "my edit", local()["/a"] to local()["/b"], state())
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a dry run shows no conflict for names that change hands`() =
        runTest {
            withBothGathers {
                sync(stays + a + b)
                write("/a", "my edit")
                assertEquals(emptyList(), shownFor(listOf(b.at("/a"), a.at("/b"))).filter { "conflict" in it.lowercase() })
            }
        }

    @Test
    fun `a dry run shows no delete of an excluded file`() =
        runTest {
            withBothGathers {
                sync(stays + listOf(o, ox, n, ny, nz))
                assertEquals(listOf("del-local /n/z"), shownFor(gone(n) + o.at("/n"), listOf("/n/y")).filter { "del" in it })
            }
        }

    private suspend fun MoveTestMirror.shownFor(
        delta: List<CloudItem>,
        exclude: List<String> = emptyList(),
    ): List<String> {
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
            }
        pass(delta, dryRun = true, reporter = reporter, exclude = exclude)
        return shown
    }

    @Test
    fun `edits of both files of a swap go up as their own, and nothing is fetched`() =
        runTest {
            withBothGathers {
                sync(stays + a + b)
                write("/a", "my edit of a")
                write("/b", "my edit of b")
                val after = listOf(b.at("/a"), a.at("/b"))
                hold(stays + after)
                fetched.clear()
                pass(after)
                quietPasses(3)
                assertEquals(emptyList(), fetched)
                assertSettled(
                    stays + after, sent = listOf("up /a", "up /b"), contents = mapOf("/a" to "my edit of b", "/b" to "my edit of a"), ids = mapOf("/a" to "id-/a", "/b" to "id-/b"),
                )
            }
        }

    // ---- what was in a folder that is gone ----

    @Test
    fun `what was in a deleted folder goes when another one takes its name, also when only the folders are told`() =
        assertThereAtOnce(listOf(o, ox, n, ny, cloudFolder("/n/s", "S"), cloudFile("/n/s/w", "w1", "W")), listOf(o.at("/n"), ox.at("/n/x")), gone(n) + o.at("/n"))

    @Test
    fun `what moved out of the deleted folder stays`() =
        assertThereAtOnce(listOf(o, ox, n, ny, nz), listOf(o.at("/n"), ox.at("/n/x"), nz.at("/z")), gone(n) + listOf(o.at("/n"), nz.at("/z")))

    @Test
    fun `what the cloud moved into the other folder under its old path stays`() =
        assertThereAtOnce(listOf(o, ox, n, ny, nz), listOf(o.at("/n"), ox.at("/n/x"), nz), gone(n) + listOf(o.at("/n"), nz))

    @Test
    fun `an unsent edit of a file that went with its folder is kept and sent`() =
        runTest {
            withBothGathers {
                sync(stays + o + ox + n + ny + nz)
                write("/n/y", "my edit")
                val after = stays + o.at("/n") + ox.at("/n/x")
                hold(after)
                pass(gone(n) + o.at("/n"))
                assertEquals(emptyList(), replacing, "not over the item that is gone: ${state()}")
                quietPasses(3)
                assertSettled(after, sent = listOf("up /n/y"), extra = mapOf("/n/y" to "my edit"))
            }
        }

    @Test
    fun `what was in the deleted folder goes also when the pass is killed before it deletes anything`() =
        runTest {
            withBothGathers {
                sync(stays + o + ox + n + ny)
                val after = stays + o.at("/n") + ox.at("/n/x")
                hold(after)
                passKilledAfterTheMerge(gone(n) + o.at("/n"))
                quietPasses(3)
                assertSettled(after)
            }
        }

    @Test
    fun `an excluded name is neither fetched nor deleted, whatever left it or took its folder`() =
        runTest {
            withBothGathers {
                sync(stays + listOf(a, o, ox, n, ny))
                val rule = listOf("/a", "/n/y")
                val delta = listOf(a.at("/b"), cloudFile("/a", "newer", "N"), o.at("/n"))
                hold(stays + delta + ox.at("/n/x"))
                pass(gone(n) + delta, exclude = rule)
                pass(emptyList(), exclude = rule)
                assertEquals(null to "y22", local()["/a"] to local()["/n/y"], state())
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `the delete safeguard counts what went with its folder`() =
        runTest {
            withBothGathers {
                val many = (1..12).map { cloudFile("/n/f$it", "f$it", "F$it") }
                sync(stays + o + n + many)
                hold(stays + o.at("/n"))
                val tripped = runCatching { pass(gone(n) + o.at("/n")) }.exceptionOrNull()
                assertEquals(SafeguardTrippedException::class, tripped?.let { it::class })
                assertEquals(12, local().keys.count { it.startsWith("/n/f") })
            }
        }

    @Test
    fun `guard - the files of a folder that a new one replaces in place are left to the normal plan`() =
        runTest {
            withBothGathers {
                sync(stays + n + ny + a)
                hold(stays + n + ny + a.at("/b"))
                pass(listOf(a.at("/b"), n))
                assertSettled(stays + n + ny + a.at("/b"))
            }
        }
}
