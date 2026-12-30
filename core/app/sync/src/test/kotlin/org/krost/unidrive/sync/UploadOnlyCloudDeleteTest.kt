package org.krost.unidrive.sync

import org.krost.unidrive.sync.OneWayMirror.Companion.BOTH
import org.krost.unidrive.sync.OneWayMirror.Companion.EDITED_LATER
import org.krost.unidrive.sync.OneWayMirror.Companion.UP
import org.krost.unidrive.sync.OneWayMirror.Companion.each
import org.krost.unidrive.sync.OneWayMirror.Companion.file
import org.krost.unidrive.sync.OneWayMirror.Companion.folder
import org.krost.unidrive.sync.OneWayMirror.Companion.gone
import org.krost.unidrive.sync.OneWayMirror.How
import org.krost.unidrive.sync.model.ConflictPolicy
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** #1783: a cloud delete that an upload-only pass does not apply here is applied by the next normal sync, and never to a file the cloud holds. */
class UploadOnlyCloudDeleteTest {
    private val a = file("/a", "a")
    private val b = file("/b", "b")
    private val c = file("/c", "c")
    private val all = ConflictPolicy.entries

    @Test
    fun `a cloud delete that upload-only passes did not apply is applied by the next normal sync`() =
        each(a, b, c, policies = all) {
            for (delta in listOf(listOf(gone(a)), emptyList(), listOf(gone(a)), emptyList())) {
                val pass = pass(UP, *delta.toTypedArray())
                assertEquals(emptyList(), pass.sent + pass.warnings)
                assertEquals("a", here()["/a"])
            }
            val normal = pass(BOTH)
            assertEquals(mapOf("/b" to "b", "/c" to "c"), here())
            assertEquals(emptyList(), normal.sent)
            assertTrue(Files.walk(root.resolve(".unidrive-trash")).use { w -> w.anyMatch { it.endsWith("a") } }, "it is in the local trash")
        }

    @Test
    fun `an edit made after the delete was left survives, and is sent`() {
        for (next in listOf(UP, BOTH)) {
            each(a, b, c, policies = all) {
                pass(UP, gone(a))
                edit("/a", "edited", EDITED_LATER)
                assertEquals(listOf("up /a"), pass(next).sent, "$next")
                repeat(2) { pass(BOTH) }
                assertEquals("edited", here()["/a"])
                assertEquals("edited", cloud["/a"])
            }
        }
    }

    @Test
    fun `a file that came back in the cloud under its path is not deleted here`() {
        val back = listOf(a, file("/a", "a", 90), file("/a", "other", 90), file("/a", "a", 90, id = "id-new"), file("/a", "other", 90, id = "id-new"))
        for (item in back) {
            for (seenBy in listOf(UP, BOTH)) {
                each(a, b, c) {
                    pass(UP, gone(a))
                    pass(seenBy, item)
                    repeat(2) { assertEquals(emptyList(), pass(BOTH).sent, "$item, $seenBy") }
                    assertEquals(item.hash!!.removePrefix("hash-"), here()["/a"], "$item, $seenBy")
                }
            }
        }
    }

    @Test
    fun `a file that came back while its path was excluded is not deleted here`() =
        each(a, b, c) {
            pass(UP, gone(a))
            exclude = listOf("/a")
            pass(UP, a)
            exclude = emptyList()
            pass(BOTH)
            assertEquals("a", here()["/a"])
        }

    @Test
    fun `a file that came back at another path is moved, not deleted`() =
        each(a, b, c) {
            pass(UP, gone(a))
            pass(BOTH, file("/z", "a", 90, id = "id-/a"))
            repeat(2) { pass(BOTH) }
            assertEquals(mapOf("/b" to "b", "/c" to "c", "/z" to "a"), here())
        }

    private val d = arrayOf(folder("/d"), file("/d/x", "x"), file("/d/y", "y"))
    private val rest = arrayOf(b, c, file("/e", "e"), file("/f", "f"), file("/g", "g"))

    @Test
    fun `a folder deleted in the cloud goes with the next normal sync, delivered alone or with its files`() {
        for (delta in listOf(d.map { gone(it) }, listOf(gone(d[0])))) {
            each(*d, *rest) {
                repeat(2) { assertEquals(emptyList(), pass(UP, *(if (it == 0) delta else emptyList()).toTypedArray()).sent) }
                assertEquals(emptyList(), pass(BOTH).sent)
                assertEquals(false, Files.exists(root.resolve("d")), "$delta")
            }
        }
    }

    @Test
    fun `a new file in a folder deleted in the cloud is sent and stays, and the deleted files go`() {
        for (firstSentBy in listOf(UP, BOTH)) {
            each(*d, *rest) {
                pass(UP, *d.map { gone(it) }.toTypedArray())
                edit("/d/new", "new")
                assertEquals(listOf("mkdir /d", "up /d/new"), pass(firstSentBy).sent, "$firstSentBy")
                repeat(3) { pass(BOTH) }
                assertEquals(mapOf("/d/new" to "new"), here().filterKeys { it.startsWith("/d/") })
                assertEquals("new", cloud["/d/new"])
            }
        }
    }

    @Test
    fun `a folder made again in the cloud keeps its new file here`() {
        for (made in listOf(listOf(folder("/d", 90, id = "id-again"), file("/d/new", "new", 90)), listOf(file("/d/new", "new", 90)), listOf(d[0], d[1], d[2], file("/d/new", "new", 90)))) {
            each(*d, *rest) {
                pass(UP, *d.map { gone(it) }.toTypedArray())
                pass(UP, *made.toTypedArray())
                // Without its folder in the listing, the folder the download makes is sent once, as after normal syncs alone.
                repeat(3) { assertEquals(emptyList(), pass(BOTH).sent - "mkdir /d", "$made") }
                val expected = made.filterNot { it.isFolder }.associate { it.path to it.hash!!.removePrefix("hash-") }
                assertEquals(expected, here().filterKeys { it.startsWith("/d/") }, "$made")
            }
        }
    }

    @Test
    fun `--propagate-deletes sends nothing for a file that is deleted on both sides`() =
        each(a, b, c) {
            pass(UP, gone(a), how = How(deletes = true))
            assertEquals("a", here()["/a"])
            delete("/a")
            assertEquals(emptyList(), pass(UP, how = How(deletes = true)).sent)
            assertEquals(emptyList(), pass(BOTH).let { it.sent + it.warnings })
            assertEquals(null, db.getEntry("/a"))
        }

    @Test
    fun `--propagate-deletes does not delete what came back in the cloud after the delete here`() =
        each(a, b, c) {
            pass(UP, gone(a), how = How(deletes = true))
            delete("/a")
            assertEquals(emptyList(), pass(UP, file("/a", "again", 90, id = "id-new"), how = How(deletes = true)).sent)
            repeat(2) { assertEquals(emptyList(), pass(BOTH).sent) }
            assertEquals("again", here()["/a"])
        }

    @Test
    fun `a file deleted or renamed here meanwhile is settled without a failure`() =
        each(a, b, c) {
            pass(UP, gone(a), gone(b))
            delete("/a")
            Files.move(root.resolve("b"), root.resolve("r"))
            val normal = pass(BOTH)
            assertEquals(0 to listOf("up /r"), normal.failed to normal.sent)
            repeat(2) { assertEquals(emptyList(), pass(BOTH).sent) }
            assertEquals(mapOf("/c" to "c", "/r" to "b"), here())
        }

    private val many = Array(60) { file("/m$it", "m$it") }

    @Test
    fun `many deletes at once meet the delete safeguard, and nothing is lost from the list`() =
        each(*many) {
            pass(UP, *many.map { gone(it) }.toTypedArray())
            assertFailsWith<SafeguardTrippedException> { pass(BOTH) }
            pass(BOTH, how = How(reason = SyncReason.WATCH_POLL))
            assertEquals(60, here().size)
            pass(BOTH, how = How(force = true))
            assertEquals(emptyMap(), here())
        }

    @Test
    fun `a delete that was left has used up none of its attempts`() =
        each(a, b, c) {
            maxAttempts = 1
            pass(UP, gone(a))
            pass(BOTH)
            assertEquals(mapOf("/b" to "b", "/c" to "c"), here())
        }

    @Test
    fun `a delete that waits is no waiting conflict`() =
        each(a, b, c) {
            assertEquals(null, pass(UP, gone(a)).counts["waiting"])
            assertEquals(0, WaitingConflictCount(db, root).also { counted -> db.getAllEntries().forEach(counted::add) }.count)
        }
}
