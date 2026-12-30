package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import kotlin.test.Test
import kotlin.test.assertEquals

/** One delta renames several items at once. Each ends under its new name here, whatever name another one had before. */
class LocalMoveOrderTest {
    private val a = cloudFile("/a", "a1", "A")
    private val b = cloudFile("/b", "b11", "B")
    private val c = cloudFile("/c", "c111", "C")

    private fun CloudItem.at(path: String) = copy(path = path, name = path.substringAfterLast('/'))

    /** [before] is synced, the cloud then holds [after]; [delta] is what the provider tells of it. */
    private suspend fun MoveTestMirror.follow(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem> = after,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        edit: MoveTestMirror.() -> Unit = {},
    ) {
        sync(before)
        edit()
        hold(after)
        pass(delta, direction = direction)
        quietPasses()
    }

    private fun assertFollowed(
        before: List<CloudItem>,
        after: List<CloudItem>,
        delta: List<CloudItem> = after,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
    ) = runTest {
        withBothGathers {
            follow(before, after, delta, direction)
            assertSettled(after)
        }
    }

    // ---- swaps and chains of files ----

    private val swapped = listOf(b.at("/a"), a.at("/b"))
    private val chained = listOf(a.at("/b"), b.at("/c"))

    @Test
    fun `two files that swap names in the cloud swap their names here`() = assertFollowed(listOf(a, b), swapped)

    @Test
    fun `two files of one size that swap names swap their names here`() {
        val b1 = cloudFile("/b", "b1", "B", 60)
        assertFollowed(listOf(a, b1), listOf(b1.at("/a"), a.at("/b")))
    }

    @Test
    fun `two files of the same content that swap names keep their rows and make no copy`() {
        val twin = cloudFile("/b", "a1", "B", 60)
        assertFollowed(listOf(a, twin), listOf(twin.at("/a"), a.at("/b")))
    }

    @Test
    fun `three files that trade names in a ring are followed`() = assertFollowed(listOf(a, b, c), listOf(a.at("/b"), b.at("/c"), c.at("/a")))

    @Test
    fun `a chain of renames, a to b and b to c, is followed`() = assertFollowed(listOf(a, b), chained)

    @Test
    fun `a long chain of renames is followed`() {
        val log = (1..12).map { cloudFile("/log.$it", "line ".repeat(it), "L$it") }
        assertFollowed(log, log.mapIndexed { i, item -> item.at("/log.${i + 2}") })
    }

    @Test
    fun `a chain with a new file at the first name is followed`() = assertFollowed(listOf(a, b), chained + cloudFile("/a", "newer", "N"))

    @Test
    fun `a chain with a new file of the same content at the first name is followed`() = assertFollowed(listOf(a, b), chained + cloudFile("/a", "a1", "N", 60))

    @Test
    fun `a file that takes the name of a file that moved into a new folder is followed`() =
        assertFollowed(listOf(a, b), listOf(a.at("/b"), cloudFolder("/d", "D"), b.at("/d/b")))

    // ---- swaps and chains of folders ----

    private val o = cloudFolder("/o", "O")
    private val ox = cloudFile("/o/x", "x1", "X")
    private val n = cloudFolder("/n", "OTHER")
    private val ny = cloudFile("/n/y", "y22", "Y")
    private val twoFolders = listOf(o, ox, n, ny)
    private val foldersSwapped = listOf(o.at("/n"), ox.at("/n/x"), n.at("/o"), ny.at("/o/y"))

    @Test
    fun `two folders that swap names are followed when the children are delivered`() = assertFollowed(twoFolders, foldersSwapped)

    @Test
    fun `two folders that swap names are followed when the folders are delivered alone`() =
        assertFollowed(twoFolders, foldersSwapped, delta = foldersSwapped.filter { it.isFolder })

    @Test
    fun `two folders with a file of the same name that swap names are followed`() {
        val nx = cloudFile("/n/x", "other", "NX")
        assertFollowed(listOf(o, ox, n, nx), listOf(o.at("/n"), ox.at("/n/x"), n.at("/o"), nx.at("/o/x")))
    }

    @Test
    fun `two folders with a file of the same name that swap names are followed when delivered alone`() {
        val nx = cloudFile("/n/x", "other", "NX")
        assertFollowed(listOf(o, ox, n, nx), listOf(o.at("/n"), ox.at("/n/x"), n.at("/o"), nx.at("/o/x")), delta = listOf(o.at("/n"), n.at("/o")))
    }

    private val foldersChained = listOf(o.at("/n"), ox.at("/n/x"), n.at("/z"), ny.at("/z/y"))

    @Test
    fun `a chain of folder renames is followed when the children are delivered`() = assertFollowed(twoFolders, foldersChained)

    @Test
    fun `a chain of folder renames is followed when the folders are delivered alone`() =
        assertFollowed(twoFolders, foldersChained, delta = foldersChained.filter { it.isFolder })

    @Test
    fun `a chain of folder renames with a new folder at the first name is followed`() =
        assertFollowed(twoFolders, foldersChained + listOf(cloudFolder("/o", "G"), cloudFile("/o/x", "fresh", "J")))

    @Test
    fun `a file and a folder that swap names are followed`() = assertFollowed(listOf(a, o, ox), listOf(a.at("/o"), o.at("/a"), ox.at("/a/x")))

    @Test
    fun `a folder and its subfolder that trade places are followed`() {
        val sub = cloudFolder("/o/s", "S")
        val sw = cloudFile("/o/s/w", "w1", "W")
        assertFollowed(listOf(o, ox, sub, sw), listOf(sub.at("/o"), sw.at("/o/w"), o.at("/o/s"), ox.at("/o/s/x")))
    }

    // ---- a new item at an old name ----

    @Test
    fun `a new folder at the old name of a renamed file, and a new file at the old name of a renamed folder`() =
        assertFollowed(
            listOf(a, o, ox),
            listOf(a.at("/a2"), cloudFolder("/a", "G"), cloudFile("/a/j", "jj", "J"), o.at("/n"), ox.at("/n/x"), cloudFile("/o", "file now", "K")),
        )

    @Test
    fun `a new item at the old name when the renamed folder is delivered alone`() {
        val fresh = listOf(cloudFolder("/o", "G"), cloudFile("/o/x", "fresh", "J"))
        assertFollowed(listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x")) + fresh, delta = listOf(o.at("/n")) + fresh)
    }

    @Test
    fun `guard - a folder whose modified time changed plans nothing`() =
        runTest {
            withBothGathers {
                sync(listOf(o, ox))
                val planned = mutableListOf<Int>()
                val reporter =
                    object : ProgressReporter by ProgressReporter.Silent {
                        override fun onActionCount(
                            total: Int,
                            preFilterTotal: Int,
                            filterReason: String?,
                        ) {
                            planned += preFilterTotal
                        }
                    }
                pass(listOf(o.copy(modified = java.time.Instant.parse("2026-05-01T00:00:00Z"))), reporter = reporter)
                assertEquals(listOf(0), planned)
                assertSettled(listOf(o, ox))
            }
        }

    // ---- items moved out of a renamed folder ----

    private val m = cloudFolder("/m", "M")

    @Test
    fun `a file moved out of a renamed folder keeps its local edit`() =
        runTest {
            withBothGathers {
                val after = listOf(o.at("/n"), m, ox.at("/m/x"))
                follow(listOf(o, ox), after) { write("/o/x", "my edit") }
                assertSettled(after, sent = listOf("up /m/x"), contents = mapOf("/m/x" to "my edit"), ids = mapOf("/m/x" to "id-/m/x"))
            }
        }

    @Test
    fun `an item moved out of two nested renamed folders is followed`() {
        val sub = cloudFolder("/o/s", "S")
        val sw = cloudFile("/o/s/w", "w1", "W")
        assertFollowed(listOf(o, ox, sub, sw), listOf(o.at("/n"), ox.at("/n/x"), sub.at("/n/t"), m, sw.at("/m/w")))
    }

    @Test
    fun `an item takes the name of one that was moved out of a renamed folder`() =
        assertFollowed(listOf(o, ox, a), listOf(o.at("/n"), m, ox.at("/m/x"), a.at("/n/x")))

    @Test
    fun `an item is moved out of a folder that is renamed onto the name of a deleted folder`() =
        assertFollowed(
            twoFolders,
            listOf(o.at("/n"), m, ox.at("/m/x")),
            delta = gone(ny, n) + listOf(o.at("/n"), m, ox.at("/m/x")),
        )

    @Test
    fun `an item that keeps its path while the folder around it is another one stays there`() {
        val nx = cloudFile("/n/x", "x1", "X")
        assertFollowed(listOf(n, nx), listOf(n.at("/z"), cloudFolder("/n", "G"), nx), delta = listOf(n.at("/z"), cloudFolder("/n", "G"), nx.copy(modified = nx.modified?.plusSeconds(60))))
    }

    // ---- deletes in a renamed folder ----

    @Test
    fun `a file deleted in a renamed folder is deleted here too`() =
        assertFollowed(listOf(o, ox, cloudFile("/o/y", "y22", "Y")), listOf(o.at("/n"), ox.at("/n/x")), delta = gone(cloudFile("/o/y", "y22", "Y")) + listOf(o.at("/n"), ox.at("/n/x")))

    @Test
    fun `a file deleted in a renamed folder is deleted here too when the folder is delivered alone`() =
        assertFollowed(listOf(o, ox, cloudFile("/o/y", "y22", "Y")), listOf(o.at("/n"), ox.at("/n/x")), delta = gone(cloudFile("/o/y", "y22", "Y")) + o.at("/n"))

    @Test
    fun `a subfolder deleted in a renamed folder is deleted here too, and what moved out of it is followed`() {
        val sub = cloudFolder("/o/s", "S")
        val sw = cloudFile("/o/s/w", "w1", "W")
        val sv = cloudFile("/o/s/v", "v22", "V")
        val after = listOf(o.at("/n"), ox.at("/n/x"), sw.at("/w"))
        assertFollowed(listOf(o, ox, sub, sw, sv), after, delta = gone(sv, sub) + after)
    }

    // ---- a name that a deleted item had ----

    @Test
    fun `an item moves into a new folder that has the name of a deleted file`() {
        val after = listOf(cloudFolder("/a", "G"), b.at("/a/b"))
        assertFollowed(listOf(a, b), after, delta = gone(a) + after)
    }

    @Test
    fun `a file takes the name of the deleted folder it was in`() = assertFollowed(listOf(o, ox), listOf(ox.at("/o")), delta = gone(o) + ox.at("/o"))

    @Test
    fun `a file renamed onto the name of a deleted file replaces it without a conflict copy`() = assertFollowed(listOf(a, b), listOf(a.at("/b")), delta = gone(b) + a.at("/b"))

    @Test
    fun `a file renamed onto the name of a deleted file of the same content replaces it without a conflict copy`() {
        val twin = cloudFile("/b", "a1", "B", 60)
        assertFollowed(listOf(a, twin), listOf(a.at("/b")), delta = gone(twin) + a.at("/b"))
    }

    @Test
    fun `an unsent edit of the deleted file is kept beside the file that took its name`() =
        runTest {
            withBothGathers {
                follow(listOf(a, b), listOf(a.at("/b")), delta = gone(b) + a.at("/b")) { write("/b", "my edit of b") }
                assertSettled(listOf(a.at("/b")), sent = listOf("up /b.conflict-local"), extra = mapOf("/b.conflict-local" to "my edit of b"), ids = mapOf("/b.conflict-local" to rows().getValue("/b.conflict-local")))
            }
        }

    @Test
    fun `a folder renamed onto the name of a deleted one replaces a file of the same name`() {
        val nx = cloudFile("/n/x", "old", "NX")
        assertFollowed(listOf(o, ox, n, nx), listOf(o.at("/n"), ox.at("/n/x")), delta = gone(nx, n) + listOf(o.at("/n"), ox.at("/n/x")))
    }

    @Test
    fun `a folder renamed onto the name of a deleted one and delivered alone replaces a file of the same name`() {
        val nx = cloudFile("/n/x", "old", "NX")
        assertFollowed(listOf(o, ox, n, nx), listOf(o.at("/n"), ox.at("/n/x")), delta = gone(nx, n) + o.at("/n"))
    }

    @Test
    fun `a folder renamed onto the name of a deleted one is followed when both are delivered alone`() =
        assertFollowed(twoFolders, listOf(o.at("/n"), ox.at("/n/x")), delta = gone(n) + o.at("/n"))

    @Test
    fun `a rename onto a deleted name with a new subfolder is followed`() {
        val fresh = listOf(cloudFolder("/n/s", "S"), cloudFile("/n/s/w", "w1", "W"))
        assertFollowed(twoFolders, listOf(o.at("/n"), ox.at("/n/x")) + fresh, delta = gone(ny, n) + listOf(o.at("/n"), ox.at("/n/x")) + fresh)
    }

    @Test
    fun `an item moves from the deleted folder into the one that took its name`() {
        val sub = cloudFolder("/n/s", "S")
        val sw = cloudFile("/n/s/w", "w1", "W")
        val after = listOf(o.at("/n"), ox.at("/n/x"), sw.at("/n/w"))
        assertFollowed(twoFolders + listOf(sub, sw), after, delta = gone(ny, sub, n) + after)
    }

    // ---- content of the user's ----

    @Test
    fun `an unsent edit of a file that takes part in a swap goes up as its own edit`() =
        runTest {
            withBothGathers {
                follow(listOf(a, b), swapped) { write("/a", "my edit of a") }
                assertSettled(swapped, sent = listOf("up /b"), contents = mapOf("/b" to "my edit of a"), ids = mapOf("/b" to "id-/b"))
            }
        }

    @Test
    fun `an unsent edit of a file in a chain goes up as its own edit`() =
        runTest {
            withBothGathers {
                follow(listOf(a, b), chained) { write("/b", "my edit of b") }
                assertSettled(chained, sent = listOf("up /c"), contents = mapOf("/c" to "my edit of b"), ids = mapOf("/c" to "id-/c"))
            }
        }

    @Test
    fun `a file the user added to a folder that swaps its name goes along with it`() =
        runTest {
            withBothGathers {
                follow(twoFolders, foldersSwapped) { write("/o/mine", "mine") }
                assertSettled(foldersSwapped, sent = listOf("up /n/mine"), extra = mapOf("/n/mine" to "mine"))
            }
        }

    @Test
    fun `a file the user added to the deleted folder is kept when another folder takes its name`() =
        runTest {
            withBothGathers {
                val after = listOf(o.at("/n"), ox.at("/n/x"))
                follow(twoFolders, after, delta = gone(ny, n) + after) { write("/n/mine", "mine") }
                assertSettled(after, sent = listOf("up /n/mine"), extra = mapOf("/n/mine" to "mine"))
            }
        }

    @Test
    fun `a file of the user's at the last name of a chain is kept beside it`() =
        runTest {
            withBothGathers {
                follow(listOf(a, b), chained) { write("/c", "mine") }
                assertSettled(chained, sent = listOf("up /c.conflict-local"), extra = mapOf("/c.conflict-local" to "mine"), ids = mapOf("/c.conflict-local" to rows().getValue("/c.conflict-local")))
            }
        }

    @Test
    fun `a file of the user's whose name looks like a parking name survives a swap`() {
        val lookalike = cloudFile("/a.unidrive-rename", "mine", "P")
        assertFollowed(listOf(a, b, lookalike), swapped + lookalike, delta = swapped)
    }

    // ---- one-way passes ----

    private val oneWay =
        listOf(
            Triple("swap", listOf(a, b), swapped),
            Triple("chain with a new file", listOf(a, b), chained + cloudFile("/a", "newer", "N")),
            Triple("same content at the old name", listOf(a), listOf(a.at("/b"), cloudFile("/a", "a1", "N", 60))),
            Triple("folder swap", twoFolders, foldersSwapped),
            Triple("a file keeps its path in another folder", listOf(n, ny), listOf(n.at("/z"), cloudFolder("/n", "G"), ny)),
            Triple("new folder at the old name", listOf(o, ox), listOf(o.at("/n"), ox.at("/n/x"), cloudFolder("/o", "G"), cloudFile("/o/x", "fresh", "J"))),
        )

    private val ontoDeletedNames =
        listOf(
            Triple("other children", twoFolders, gone(ny, n) + listOf(o.at("/n"), ox.at("/n/x"))),
            Triple("a child of the same name", listOf(o, ox, n, cloudFile("/n/x", "old", "NX")), gone(cloudFile("/n/x", "old", "NX"), n) + listOf(o.at("/n"), ox.at("/n/x"))),
            Triple("folder alone", twoFolders, gone(ny, n) + o.at("/n")),
            Triple("a file", listOf(a, b), gone(b) + a.at("/b")),
        )

    private fun assertOntoDeletedNameFollowed(direction: SyncDirection) =
        runTest {
            val failures = mutableListOf<String>()
            for ((name, before, delta) in ontoDeletedNames) {
                try {
                    withBothGathers {
                        val after = delta.filterNot { it.deleted }.let { live -> if (name == "folder alone") live + ox.at("/n/x") else live }
                        follow(before, after, delta, direction)
                        assertSettled(after)
                    }
                } catch (e: AssertionError) {
                    failures += "$name: ${e.message}"
                }
            }
            assertEquals("", failures.joinToString("\n"))
        }

    @Test
    fun `a download-only pass over a rename onto a deleted name follows it, and the next normal pass sends nothing`() = assertOntoDeletedNameFollowed(SyncDirection.DOWNLOAD)

    @Test
    fun `an upload-only pass over a rename onto a deleted name sends nothing, and the next normal pass follows it`() = assertOntoDeletedNameFollowed(SyncDirection.UPLOAD)

    @Test
    fun `a file renamed and then deleted in the cloud during upload-only passes is deleted here by the next normal pass`() =
        runTest {
            withBothGathers {
                sync(listOf(a, b, c))
                hold(listOf(b, c, a.at("/a2")))
                pass(listOf(a.at("/a2")), direction = SyncDirection.UPLOAD)
                hold(listOf(b, c))
                pass(gone(a.at("/a2")), direction = SyncDirection.UPLOAD)
                quietPasses()
                assertSettled(listOf(b, c))
            }
        }

    private fun assertOneWayFollowed(direction: SyncDirection) =
        runTest {
            val failures = mutableListOf<String>()
            for ((name, before, after) in oneWay) {
                try {
                    withBothGathers {
                        follow(before, after, direction = direction)
                        assertSettled(after)
                    }
                } catch (e: AssertionError) {
                    failures += "$name: ${e.message}"
                }
            }
            assertEquals("", failures.joinToString("\n"))
        }

    @Test
    fun `a download-only pass over the same deltas follows them, and the next normal pass sends nothing`() = assertOneWayFollowed(SyncDirection.DOWNLOAD)

    @Test
    fun `an upload-only pass over the same deltas sends nothing, and the next normal pass follows them`() = assertOneWayFollowed(SyncDirection.UPLOAD)
}
