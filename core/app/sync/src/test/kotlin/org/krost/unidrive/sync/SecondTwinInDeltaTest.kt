package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * A drive that keeps duplicates: an incremental delta brings a second item of a name whose first item is tracked and not in
 * the delta, or changes the second and deletes the first. The streaming gather plans each page before it knows that, and must still end where the buffered one does.
 */
class SecondTwinInDeltaTest {
    private val first = file(A, "/dup.txt", "first")
    private val second = file(B, "/dup.txt", "second", 1)
    private val other = file(C, "/other", "other")
    private val twinName = "/dup (dup-bbbbbbbb).txt"
    private val both = mapOf("/dup.txt" to A, twinName to B, "/other" to C)

    @Test
    fun `the tracked file keeps its row, its bytes and its id, and the second arrives once beside it`() =
        everywhere {
            sync(first, other)
            pass(listOf(second))
            assertSettled(both)
            assertEquals(listOf(A, C, B), fetched)
        }

    @Test
    fun `the passes after it send nothing`() =
        everywhere {
            sync(first, other)
            pass(listOf(second))
            repeat(4) { pass() }
            assertSettled(both)
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `a later edit of the name reaches the first item`() =
        everywhere {
            sync(first, other)
            pass(listOf(second))
            write("/dup.txt", "edited")
            repeat(3) { pass() }
            assertEquals(listOf("up $A"), sent)
            assertEquals("edited", contentOf(A))
            assertSettled(both)
        }

    @Test
    fun `a later delete of the name reaches the first item`() =
        everywhere {
            sync(first, other)
            pass(listOf(second))
            delete("/dup.txt")
            repeat(3) { pass() }
            assertEquals(listOf("del $A"), sent)
            assertSettled(both - "/dup.txt")
        }

    @Test
    fun `an unsent edit of the first file survives and is sent to it`() =
        everywhere {
            for (p in ConflictPolicy.entries) {
                for (days in listOf(1L, 1_000L)) {
                    reset(p)
                    sync(first, other)
                    write("/dup.txt", "edited", days)
                    pass(listOf(second))
                    repeat(3) { pass() }
                    assertEquals(listOf("up $A"), sent, "$p, $days")
                    assertEquals("edited", contentOf(A), "$p, $days")
                    assertSettled(both)
                }
            }
        }

    @Test
    fun `an unsent delete of the first file goes to it alone`() =
        everywhere {
            sync(first, other)
            delete("/dup.txt")
            pass(listOf(second))
            repeat(3) { pass() }
            assertEquals(listOf("del $A"), sent)
            assertSettled(both - "/dup.txt")
        }

    @Test
    fun `a second file with the same content does not take the row either`() =
        everywhere {
            sync(first, other)
            pass(listOf(file(B, "/dup.txt", "first", 1)))
            repeat(3) { pass() }
            assertSettled(both)
        }

    @Test
    fun `the page of the tracked file may come before or after, near or far`() =
        everywhere {
            val filler = listOf(other)
            for (tracked in listOf(first, file(A, "/dup.txt", "first, changed", 2))) {
                for (pages in listOf(
                    listOf(listOf(second, tracked)),
                    listOf(listOf(second), listOf(tracked)),
                    listOf(listOf(tracked), listOf(second)),
                    listOf(listOf(second), filler, filler, listOf(tracked)),
                    listOf(listOf(tracked), filler, filler, listOf(second)),
                )) {
                    reset()
                    sync(first, other)
                    pass(*pages.toTypedArray())
                    repeat(3) { pass() }
                    assertSettled(both)
                    assertEquals(emptyList(), sent)
                }
            }
        }

    @Test
    fun `a file that replaces the deleted one takes the name`() =
        everywhere {
            val gone = first.gone()
            for (pages in listOf(listOf(listOf(gone, second)), listOf(listOf(gone), listOf(other), listOf(second)), listOf(listOf(second), listOf(other), listOf(gone)))) {
                reset()
                sync(first, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(mapOf("/dup.txt" to B, "/other" to C))
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a tracked item renamed onto the name moves to the decorated one`() =
        everywhere {
            for (content in listOf("second", "second, changed")) {
                reset()
                sync(first, other, file(B, "/old", "second", 1))
                pass(listOf(file(B, "/dup.txt", content, 2)))
                repeat(3) { pass() }
                assertSettled(both)
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a second folder of the name arrives beside the first with what is in it`() =
        everywhere {
            val docs = folder(A, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = A)
            val docs2 = folder(B, "/docs")
            val x2 = file("dddddddd-1", "/docs/x", "x2", 1).copy(parentId = B)
            val new = file("eeeeeeee-1", "/docs/new", "n2", 1).copy(parentId = B)
            for (pages in listOf(
                listOf(listOf(docs2, x2, new)),
                listOf(listOf(docs2), listOf(other), listOf(x2, new)),
                listOf(listOf(x2, new), listOf(other), listOf(docs2)),
            )) {
                reset()
                sync(docs, x, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(
                    mapOf("/docs" to A, "/docs/x" to x.id, "/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/x" to x2.id, "/docs (dup-bbbbbbbb)/new" to new.id, "/other" to C),
                )
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a new file in a known second folder arrives there and not in the first`() =
        everywhere {
            sync(folder(A, "/docs"), folder(B, "/docs"), other)
            val new = file("eeeeeeee-1", "/docs/new", "n2", 1).copy(parentId = B)
            pass(listOf(new))
            repeat(3) { pass() }
            assertSettled(mapOf("/docs" to A, "/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/new" to new.id, "/other" to C))
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `two files of one name in two folders of one name each arrive in their own, also when one was here before the other was listed`() =
        everywhere {
            val filler = listOf(other)
            // Either id may be the smaller one, which decides who holds the name while the pages arrive.
            for ((idA, idB) in listOf("cccccccc-1" to "dddddddd-1", "dddddddd-1" to "cccccccc-1")) {
                val x = file(idA, "/docs/x", "of A").copy(parentId = A)
                val x2 = file(idB, "/docs/x", "in B", 1).copy(parentId = B)
                for ((early, late) in listOf(x to x2, x2 to x)) {
                    for (edited in listOf(false, true)) {
                        for (known in listOf(true, false)) {
                            val where = "early=${early.parentId} ids=$idA,$idB edited=$edited known=$known"
                            val editsA = edited && streaming && early === x
                            reset()
                            val folders = listOf(folder(A, "/docs"), folder(B, "/docs"))
                            if (known) sync(*folders.toTypedArray(), other)
                            onceHere("/docs/x") { if (edited && streaming) write("/docs/x", "my own") }
                            pass(if (known) listOf(early) else folders + early, filler, filler, listOf(late))
                            assertEquals(if (streaming) 1 else 0, seenEarly, "$where: the early file was here before the last page")
                            for (pass in 0..1) {
                                if (pass == 1) repeat(2) { pass() }
                                val here = local()
                                assertEquals("in B", here["/docs (dup-bbbbbbbb)/x"], "$where, after pass $pass: ${state()}")
                                // An edit of the file that rightly is there goes to its item; any other changes no item.
                                assertEquals(if (editsA && pass == 1) "my own" else "of A", contentOf(idA), "$where, after pass $pass: ${state()}")
                                assertEquals("in B", contentOf(idB), "$where: ${state()}")
                                assertEquals(idB, rows()["/docs (dup-bbbbbbbb)/x"], "$where, after pass $pass: ${state()}")
                                assertEquals(idA, rows()["/docs/x"], "$where, after pass $pass: ${state()}")
                                if (edited && streaming) {
                                    assertEquals(1, here.values.count { it == "my own" }, "$where: the edit is here ${state()}")
                                } else {
                                    assertEquals("of A", here["/docs/x"], "$where, after pass $pass: ${state()}")
                                    assertEquals(emptyList(), sent, where)
                                }
                            }
                        }
                    }
                }
            }
        }

    @Test
    fun `the same below a folder that has another name here`() =
        everywhere {
            mkdir("/Bilder")
            val a = file(A, "/Pictures/dup.txt", "first")
            val pictures = folder("cccccccc-1", "/Pictures")
            sync(pictures, a, other)
            pass(listOf(pictures, file(B, "/Pictures/dup.txt", "second", 1)))
            repeat(3) { pass() }
            assertEquals(mapOf("/Bilder/dup (dup-bbbbbbbb).txt" to "second", "/Bilder/dup.txt" to "first", "/other" to "other"), local(), state())
            assertEquals(A to B, rows()["/Bilder/dup.txt"] to rows()["/Bilder/dup (dup-bbbbbbbb).txt"], state())
            assertEquals(emptyList(), sent, state())
        }

    @Test
    fun `a file with the name of a tracked folder arrives beside it`() =
        everywhere {
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = A)
            sync(folder(A, "/docs"), x, other)
            pass(listOf(file(B, "/docs", "a file", 1)))
            repeat(3) { pass() }
            assertSettled(mapOf("/docs" to A, "/docs/x" to x.id, "/docs (dup-bbbbbbbb)" to B, "/other" to C))
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `guard - both of one listing are kept as before`() =
        everywhere {
            for (pages in listOf(listOf(listOf(second, first, other)), listOf(listOf(second), listOf(other), listOf(first)))) {
                reset()
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertEquals(setOf(A, B, C), rows().values.toSet(), state())
                assertEquals(rows().mapValues { contentOf(it.value) }, local(), state())
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `an unsent change of the first file is sent once also when the second looks the same`() =
        everywhere {
            for (change in listOf("up", "del")) {
                reset()
                sync(first, other)
                if (change == "up") write("/dup.txt", "edited") else delete("/dup.txt")
                pass(listOf(first.copy(id = B)))
                repeat(3) { pass() }
                assertEquals(listOf("$change $A"), sent)
                assertSettled(if (change == "up") both else both - "/dup.txt")
            }
        }

    @Test
    fun `the delete of the first file arrives also when the delta changes the second`() =
        everywhere {
            for (content in listOf("second", "second, changed")) {
                val changed = file(B, "/dup.txt", content, 2)
                for (pages in everyOrder(first.gone(), changed)) {
                    reset()
                    sync(first, second, other)
                    assertSettled(both)
                    pass(*pages.toTypedArray())
                    assertSettled(both - "/dup.txt")
                    assertEquals(content, contentOf(B))
                    repeat(3) { pass() }
                    assertSettled(both - "/dup.txt")
                    assertEquals(emptyList(), sent)
                }
            }
        }

    @Test
    fun `the delete of the second file arrives also when the delta changes the first`() =
        everywhere {
            for (pages in everyOrder(second.gone(), file(A, "/dup.txt", "first, changed", 2))) {
                reset()
                sync(first, second, other)
                pass(*pages.toTypedArray())
                assertSettled(mapOf("/dup.txt" to A, "/other" to C))
                repeat(3) { pass() }
                assertSettled(mapOf("/dup.txt" to A, "/other" to C))
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `the delete of both arrives`() =
        everywhere {
            for (pages in everyOrder(first.gone(), second.gone())) {
                reset()
                sync(first, second, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(mapOf("/other" to C))
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a late delete of another item with the name takes neither of the two`() =
        everywhere {
            val changed = file(B, "/dup.txt", "second, changed", 2)
            for (pages in everyOrder(file("99999999-1", "/dup.txt", "older").gone(), changed)) {
                reset()
                sync(first, second, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(both)
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a new file takes the name of the deleted one while the second changes and keeps its own`() =
        everywhere {
            val changed = file(B, "/dup.txt", "second, changed", 2)
            for (id in listOf("11111111-1", "cccccccc-1")) {
                val new = file(id, "/dup.txt", "new", 3)
                for (order in listOf(listOf(first.gone(), changed, new), listOf(changed, first.gone(), new), listOf(new, changed, first.gone()), listOf(changed, new, first.gone()))) {
                    for (pages in listOf(listOf(order), order.map(::listOf))) {
                        reset()
                        sync(first, second, other)
                        pass(*pages.toTypedArray())
                        repeat(3) { pass() }
                        assertSettled(mapOf("/dup.txt" to id, twinName to B, "/other" to C))
                        assertEquals(emptyList(), sent)
                    }
                }
            }
        }

    @Test
    fun `of three the first is deleted while both others change, and they keep their names`() =
        everywhere {
            val third = file("cccccccc-1", "/dup.txt", "third", 1)
            val order = listOf(first.gone(), file(B, "/dup.txt", "second, changed", 2), file(third.id, "/dup.txt", "third, changed", 2))
            for (items in listOf(order, order.reversed(), listOf(order[1], order[0], order[2]))) {
                for (pages in listOf(listOf(items), items.map(::listOf))) {
                    reset()
                    sync(first, second, third, other)
                    pass(*pages.toTypedArray())
                    repeat(3) { pass() }
                    assertSettled(mapOf(twinName to B, "/dup (dup-cccccccc).txt" to third.id, "/other" to C))
                    assertEquals(emptyList(), sent)
                }
            }
        }

    @Test
    fun `the first folder is deleted with what is in it while the second and a file in it change`() =
        everywhere {
            val docs = folder(A, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = A)
            val docs2 = folder(B, "/docs")
            val x2 = file("dddddddd-1", "/docs/x", "x2", 1).copy(parentId = B)
            val changed = file("dddddddd-1", "/docs/x", "x2, changed", 2).copy(parentId = B)
            for (items in listOf(listOf(docs.gone(), x.gone(), docs2, changed), listOf(docs2, changed, x.gone(), docs.gone()), listOf(docs2, docs.gone(), changed))) {
                for (pages in listOf(listOf(items), items.map(::listOf))) {
                    reset()
                    sync(docs, x, docs2, x2, other)
                    pass(*pages.toTypedArray())
                    dropFromCloud(x.id)
                    repeat(3) { pass() }
                    assertSettled(mapOf("/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/x" to x2.id, "/other" to C))
                    assertEquals(emptyList(), sent)
                }
            }
        }

    @Test
    fun `the same for two files of one name in a second folder`() =
        everywhere {
            val docs = folder(A, "/docs")
            val docs2 = folder(B, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = B)
            val x2 = file("dddddddd-1", "/docs/x", "x2", 1).copy(parentId = B)
            val changed = file("dddddddd-1", "/docs/x", "x2, changed", 2).copy(parentId = B)
            for (pages in everyOrder(x.gone(), changed)) {
                reset()
                sync(docs, docs2, x, x2, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(mapOf("/docs" to A, "/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/x (dup-dddddddd)" to x2.id, "/other" to C))
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `a changed duplicate whose plain-name file is already gone leaves no conflict copy`() =
        everywhere {
            sync(first, second, other)
            pass(listOf(first.gone()))
            assertSettled(mapOf(twinName to B, "/other" to C))
            pass(listOf(file(B, "/dup.txt", "second, changed", 2)))
            assertSettled(mapOf(twinName to B, "/other" to C))
            assertEquals("second, changed", contentOf(B))
            assertEquals(emptyList(), sent)
            repeat(3) { pass() }
            assertSettled(mapOf(twinName to B, "/other" to C))
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `a changed file inside a second folder leaves no conflict copy`() =
        everywhere {
            val docs = folder(A, "/docs")
            val docs2 = folder(B, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = B)
            sync(docs, docs2, x, other)
            pass(listOf(file("cccccccc-1", "/docs/x", "x1, changed", 2).copy(parentId = B)))
            assertSettled(mapOf("/docs" to A, "/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/x" to x.id, "/other" to C))
            assertEquals("x1, changed", contentOf(x.id))
            assertEquals(emptyList(), sent)
            repeat(3) { pass() }
            assertSettled(mapOf("/docs" to A, "/docs (dup-bbbbbbbb)" to B, "/docs (dup-bbbbbbbb)/x" to x.id, "/other" to C))
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `a changed file moved from the second folder into the first arrives there`() =
        everywhere {
            val docs = folder(A, "/docs")
            val docs2 = folder(B, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = B)
            sync(docs, docs2, x, other)
            pass(listOf(file("cccccccc-1", "/docs/x", "x1, changed", 2).copy(parentId = A)))
            val moved = mapOf("/docs" to A, "/docs (dup-bbbbbbbb)" to B, "/docs/x" to x.id, "/other" to C)
            assertSettled(moved)
            assertEquals("x1, changed", contentOf(x.id))
            assertEquals(emptyList(), sent)
            val before = fetched.size
            pass()
            assertSettled(moved)
            assertEquals(before, fetched.size)
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `an unsent edit of a changed file moved out of the second folder is kept as a conflict copy`() =
        everywhere {
            val docs = folder(A, "/docs")
            val docs2 = folder(B, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = B)
            sync(docs, docs2, x, other)
            write("/docs (dup-bbbbbbbb)/x", "my own")
            pass(listOf(file("cccccccc-1", "/docs/x", "x1, changed", 2).copy(parentId = A)))
            repeat(3) { pass() }
            val here = local()
            assertEquals("x1, changed", here["/docs/x"], state())
            assertEquals(null, here["/docs (dup-bbbbbbbb)/x"], state())
            assertEquals(1, here.values.count { it == "my own" }, state())
            assertEquals("x1, changed", contentOf(x.id), state())
        }

    @Test
    fun `an unsent edit of a changed duplicate whose plain-name file is already gone is kept as a conflict copy`() =
        everywhere {
            sync(first, second, other)
            pass(listOf(first.gone()))
            write(twinName, "my own")
            pass(listOf(file(B, "/dup.txt", "second, changed", 2)))
            repeat(3) { pass() }
            val here = local()
            assertEquals("second, changed", here[twinName], state())
            assertEquals(1, here.values.count { it == "my own" }, state())
            assertEquals("second, changed", contentOf(B), state())
        }

    @Test
    fun `an unsent edit of a changed file inside a second folder is kept as a conflict copy`() =
        everywhere {
            val docs = folder(A, "/docs")
            val docs2 = folder(B, "/docs")
            val x = file("cccccccc-1", "/docs/x", "x1").copy(parentId = B)
            sync(docs, docs2, x, other)
            write("/docs (dup-bbbbbbbb)/x", "my own")
            pass(listOf(file("cccccccc-1", "/docs/x", "x1, changed", 2).copy(parentId = B)))
            val here = local()
            assertEquals("x1, changed", here["/docs (dup-bbbbbbbb)/x"], state())
            assertEquals(1, here.entries.count { it.key.startsWith("/docs (dup-bbbbbbbb)/x.conflict-local-") && it.value == "my own" }, state())
            assertEquals("x1, changed", contentOf(x.id), state())
        }

    @Test
    fun `the same below a folder that has another name here, for a delete`() =
        everywhere {
            val pictures = folder("cccccccc-1", "/Pictures")
            val a = file(A, "/Pictures/dup.txt", "first")
            val changed = file(B, "/Pictures/dup.txt", "second, changed", 2)
            for (pages in everyOrder(a.gone(), changed)) {
                reset()
                mkdir("/Bilder")
                sync(pictures, a, file(B, "/Pictures/dup.txt", "second", 1), other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertEquals(mapOf("/Bilder/dup (dup-bbbbbbbb).txt" to "second, changed", "/other" to "other"), local(), state())
                assertEquals(emptyList(), sent, state())
            }
        }

    @Test
    fun `an unsent change here ends as it does when the delete and the change come one after the other`() =
        everywhere {
            val changed = file(B, "/dup.txt", "second, changed", 2)
            val unsent =
                mapOf<String, World.() -> Unit>(
                    "edit of the first" to { write("/dup.txt", "my own") },
                    "edit of the second" to { write(twinName, "my own") },
                    "delete of the second" to { delete(twinName) },
                )
            for ((what, change) in unsent) {
                for (p in ConflictPolicy.entries) {
                    suspend fun outcome(vararg deltas: List<List<CloudItem>>): List<Any> {
                        reset(p)
                        sync(first, second, other)
                        change()
                        for (delta in deltas) pass(*delta.toTypedArray())
                        repeat(3) { pass() }
                        return listOf(local().values.sortedBy { it }, cloud(), sent.toList()).map { it.toString().replace(Regex("-local-\\w+"), "-local") }
                    }
                    val apart = listOf(listOf(listOf(first.gone())), listOf(listOf(changed))).let { if ("first" in what) it else it.reversed() }.let { outcome(*it.toTypedArray()) }
                    for (pages in everyOrder(first.gone(), changed)) {
                        assertEquals(apart, outcome(pages), "$what, $p, ${pages.map { page -> page.map { it.id } }}: ${state()}")
                    }
                }
            }
        }

    @Test
    fun `a full listing ends in the same state`() =
        everywhere {
            sync(first, second, other)
            pass(listOf(other, file(B, "/dup.txt", "second, changed", 2)), listing = true)
            assertSettled(both - "/dup.txt")
            repeat(2) { pass(cloudItems(), listing = true) }
            pass()
            assertSettled(both - "/dup.txt")
            assertEquals(emptyList(), sent)
        }

    @Test
    fun `two kept duplicates that change in one delta leave the name to the first file`() =
        everywhere {
            val third = file("cccccccc-1", "/dup.txt", "third", 1)
            val changes = everyOrder(file(B, "/dup.txt", "second, changed", 2), file(third.id, "/dup.txt", "third, changed", 2))
            for (pages in changes) {
                reset()
                sync(first, second, third, other)
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(both + ("/dup (dup-cccccccc).txt" to third.id))
                assertEquals(emptyList(), sent)
            }
        }

    @Test
    fun `an unsent delete of the first file is not sent when the cloud deleted it too`() =
        everywhere {
            for (pages in everyOrder(first.gone(), file(B, "/dup.txt", "second, changed", 2))) {
                reset()
                sync(first, second, other)
                delete("/dup.txt")
                pass(*pages.toTypedArray())
                repeat(3) { pass() }
                assertSettled(both - "/dup.txt")
                assertEquals(emptyList(), sent)
            }
        }

    /** The two changes in both orders, on one page, on two, and with pages between them. */
    private fun everyOrder(
        a: CloudItem,
        b: CloudItem,
    ): List<List<List<CloudItem>>> =
        listOf(a to b, b to a).flatMap { (x, y) ->
            listOf(listOf(listOf(x, y)), listOf(listOf(x), listOf(y)), listOf(listOf(x), listOf(other), listOf(other), listOf(y)))
        }

    private fun file(
        id: String,
        path: String,
        content: String,
        day: Long = 0,
    ) = CloudItem(id, path.substringAfterLast('/'), path, content.length.toLong(), false, Instant.parse("2026-03-01T12:00:00Z").plusSeconds(day * 86_400), null, "hash-$content", null)

    private fun folder(
        id: String,
        path: String,
    ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

    private fun CloudItem.gone() = copy(deleted = true)

    private fun everywhere(scenario: suspend World.() -> Unit) =
        runTest {
            val failures =
                listOf(false, true).mapNotNull { streaming ->
                    val world = World(streaming)
                    try {
                        world.scenario()
                        null
                    } catch (e: AssertionError) {
                        "${if (streaming) "STREAMED" else "BUFFERED"}: ${e.message}"
                    } finally {
                        world.close()
                    }
                }
            assertEquals("", failures.joinToString("\n"))
        }

    private class World(
        val streaming: Boolean,
    ) {
        private lateinit var root: Path
        private lateinit var db: StateDatabase
        private lateinit var drive: Drive
        private var policy = ConflictPolicy.KEEP_BOTH
        val sent get() = drive.sent
        val fetched get() = drive.fetched

        init {
            open()
        }

        private fun open() {
            root = TestScratch.directory("second-twin")
            db = StateDatabase(TestScratch.directory("second-twin-db").resolve("state.db")).also { it.initialize() }
            drive = Drive()
        }

        fun reset(policy: ConflictPolicy = ConflictPolicy.KEEP_BOTH) {
            close()
            this.policy = policy
            open()
        }

        fun close() = db.close()

        suspend fun sync(vararg items: CloudItem) {
            pass(items.toList())
            assertEquals(emptyList(), sent)
        }

        /** The delta has these pages and, on the first, what the engine did in the pass before. */
        suspend fun pass(
            vararg pages: List<CloudItem>,
            listing: Boolean = false,
        ) {
            if (listing) drive.held.keys.retainAll(pages.toList().flatten().mapTo(HashSet()) { it.id })
            drive.deltaIsFullListing = listing
            drive.deliver(pages.toList())
            SyncEngine(
                provider = drive,
                db = db,
                syncRoot = root,
                conflictPolicy = policy,
                reporter = ProgressReporter.Silent,
                streamingReconciliation = streaming,
                xdgUserDirsOverridesForTest = mapOf("XDG_PICTURES_DIR" to "Bilder"),
            ).syncOnce(forceDelete = true)
        }

        var seenEarly = 0

        /** The last page of the next delta comes only when a streamed download has written the row of [path]; then [act]. */
        fun onceHere(
            path: String,
            act: () -> Unit,
        ) {
            seenEarly = 0
            drive.beforeLastPage = {
                if (streaming) {
                    kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
                        repeat(300) { if (db.getEntry(path)?.isHydrated != true) Thread.sleep(10) }
                    }
                }
                if (db.getEntry(path)?.isHydrated == true) seenEarly = 1
                act()
            }
        }

        fun cloudItems() = drive.held.values.toList()

        fun dropFromCloud(id: String) = drive.held.remove(id)

        fun cloud() = drive.held.values.map { "${it.path}=${it.hash}" }.sorted()

        fun contentOf(id: String) = drive.held[id]?.hash?.removePrefix("hash-")

        fun write(
            path: String,
            content: String,
            day: Long = 500,
        ) {
            val file = root.resolve(path.drop(1))
            Files.writeString(file, content)
            Files.setLastModifiedTime(file, FileTime.from(Instant.parse("2026-02-27T12:00:00Z").plusSeconds(day * 86_400)))
        }

        fun mkdir(path: String) = Files.createDirectories(root.resolve(path.drop(1)))

        fun delete(path: String) = Files.delete(root.resolve(path.drop(1)))

        fun local(): Map<String, String?> =
            Files.walk(root).use { w -> w.filter { it.isRegularFile() }.toList() }
                .associate { "/" + root.relativize(it).toString().replace('\\', '/') to it.readText() }.toSortedMap()

        fun rows(): Map<String, String> = db.getAllEntries().associate { it.path to (it.remoteId ?: "no id") }.toSortedMap()

        fun state() = "cloud=${drive.held.values.map { "${it.path}#${it.id}=${it.hash}" }} local=${local()} rows=${rows()} sent=$sent"

        /** The rows are [expected] (path to id), every file here has its item's bytes, and the cloud has nothing else. */
        fun assertSettled(expected: Map<String, String>) {
            assertEquals(expected.toSortedMap(), rows(), state())
            assertEquals(expected.values.toSet(), drive.held.keys, state())
            assertEquals(expected.filterValues { drive.held.getValue(it).isFolder.not() }.mapValues { contentOf(it.value) }.toSortedMap(), local(), state())
        }
    }

    /** A drive with ids of its own that keeps duplicate names. */
    private class Drive : CloudProvider {
        override val id = "second-twin-drive"
        override val displayName = "Second Twin Drive"
        override var isAuthenticated = true
        override val allowsDuplicateNames = true
        override var deltaIsFullListing = false

        val held = LinkedHashMap<String, CloudItem>()
        val sent = mutableListOf<String>()
        val fetched = mutableListOf<String>()
        private val own = mutableListOf<CloudItem>()
        private var pages = emptyList<List<CloudItem>>()
        private var passes = 0
        var beforeLastPage: suspend () -> Unit = {}

        fun deliver(delivered: List<List<CloudItem>>) {
            passes++
            for (item in delivered.flatten()) if (item.deleted) held.remove(item.id) else held[item.id] = item
            pages = if (delivered.isEmpty()) listOf(own.toList()) else listOf(own + delivered.first()) + delivered.drop(1)
            own.clear()
        }

        override fun capabilities(): Set<Capability> = setOf(Capability.Delta)

        override suspend fun authenticate() {}

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage {
            // Without a cursor the whole drive is listed.
            if (cursor.isNullOrEmpty() && passes > 1) pages = listOf(held.values.toList())
            val at = cursor?.substringAfter("page-", "")?.toIntOrNull() ?: 0
            val last = at == pages.lastIndex
            if (last) beforeLastPage().also { beforeLastPage = {} }
            return DeltaPage(pages[at], if (last) "pass-$passes" else "page-${at + 1}", hasMore = !last, complete = true)
        }

        override suspend fun listChildren(path: String) = held.values.filter { it.path.substringBeforeLast('/').ifEmpty { "/" } == path }

        override suspend fun getMetadata(path: String) = held.values.first { it.path == path }

        override suspend fun download(
            remotePath: String,
            destination: Path,
        ): Long = error("a name is not one item here")

        override suspend fun downloadById(
            remoteId: String,
            remotePath: String,
            destination: Path,
        ): Long {
            synchronized(fetched) { fetched += remoteId }
            Files.createDirectories(destination.parent)
            Files.writeString(destination, checkNotNull(held.getValue(remoteId).hash).removePrefix("hash-"))
            return Files.size(destination)
        }

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            val id = existingRemoteId ?: "ffffffff-${sent.size}"
            sent += "up ${existingRemoteId ?: "new $remotePath"}"
            val content = localPath.readText()
            val item = CloudItem(id, remotePath.substringAfterLast('/'), remotePath, content.length.toLong(), false, Instant.parse("2026-06-01T12:00:00Z"), null, "hash-$content", null)
            held[id] = item
            own += item
            return item
        }

        override suspend fun deleteById(
            remoteId: String,
            remotePath: String,
        ) {
            sent += "del $remoteId"
            held.remove(remoteId)?.let { own += it.copy(deleted = true) }
        }

        override suspend fun delete(
            remotePath: String,
            ifMatchETag: String?,
        ) = error("a name is not one item here")

        override suspend fun createFolder(path: String): CloudItem = error("no folder is created here")

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = error("a name is not one item here")

        override suspend fun quota() = QuotaInfo(total = 0, used = 0, remaining = 0)
    }

    private companion object {
        const val A = "aaaaaaaa-1"
        const val B = "bbbbbbbb-1"
        const val C = "ffffffff-c"
    }
}
