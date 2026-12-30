package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.OneWayMirror.Companion.BOTH
import org.krost.unidrive.sync.OneWayMirror.Companion.DOWN
import org.krost.unidrive.sync.OneWayMirror.Companion.EDITED_LATER
import org.krost.unidrive.sync.OneWayMirror.Companion.MERGE
import org.krost.unidrive.sync.OneWayMirror.Companion.PLAN
import org.krost.unidrive.sync.OneWayMirror.Companion.UP
import org.krost.unidrive.sync.OneWayMirror.Companion.each
import org.krost.unidrive.sync.OneWayMirror.Companion.file
import org.krost.unidrive.sync.OneWayMirror.Companion.folder
import org.krost.unidrive.sync.OneWayMirror.Companion.gone
import org.krost.unidrive.sync.ignore.IgnoreSettings
import org.krost.unidrive.sync.OneWayMirror.How
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.sync.model.ConflictPolicy.KEEP_BOTH
import org.krost.unidrive.sync.model.ConflictPolicy.LAST_WRITER_WINS
import org.krost.unidrive.sync.model.SyncAction
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

/** #1777: a one-way pass keeps its direction for a file that was changed on both sides. What it may not settle waits for a normal sync. */
class OneWayConflictTest {
    private val a = file("/a", "old")
    private val older = file("/a", "cloud", 60)
    private val newer = file("/a", "cloud", 60 * 24 * 30)
    private val all = ConflictPolicy.entries
    private val waiting = mapOf("/a" to "mine")
    private val keptBoth = mapOf("/a" to "cloud", "/a.copy" to "mine")

    private fun OneWayMirror.copies() = here().mapKeys { it.key.replace(Regex("""^/a.*copy.*"""), "/a.copy") }

    private fun OneWayMirror.cloudCopies() = cloudFiles().mapKeys { it.key.replace(Regex("""^/a.*copy.*"""), "/a.copy") }

    @Test
    fun `an upload-only pass changes no local file when a file was changed on both sides`() =
        each(a, policies = all) {
            edit("/a", "mine")
            assertEquals(emptyList(), pass(UP, newer).fetched)
            assertEquals(waiting, here())
        }

    @Test
    fun `a download-only pass sends nothing when a file was changed on both sides`() {
        for (change in listOf(older, newer, gone(a), gone(a, 60), gone(a, 60 * 24 * 30))) {
            each(a, policies = all) {
                edit("/a", "mine")
                assertEquals(emptyList(), pass(DOWN, change).sent, "$change")
            }
        }
    }

    @Test
    fun `a normal sync after a one-way pass still finds the conflict and keeps both versions`() =
        each(a) {
            edit("/a", "mine")
            pass(UP, older)
            assertEquals(waiting, here())
            assertEquals(1, pass(BOTH).conflicts)
            assertEquals(keptBoth, copies())
            assertEquals(keptBoth, cloudCopies())
        }

    @Test
    fun `an edit made after a one-way pass left a conflict does not replace the cloud's version`() =
        each(a) {
            edit("/a", "mine")
            pass(UP, older)
            edit("/a", "mine, later", EDITED_LATER)
            assertEquals(emptyList(), pass(UP).sent)
            assertEquals("cloud", cloud["/a"])
            pass(BOTH)
            assertEquals(mapOf("/a" to "cloud", "/a.copy" to "mine, later"), copies())
        }

    @Test
    fun `a one-way pass settles a conflict whose result stays on its own side`() {
        class Row(val direction: SyncDirection, val policy: ConflictPolicy, val change: CloudItem, val here: Map<String, String>, val cloud: Map<String, String>)
        val mine = mapOf("/a" to "mine")
        val theirs = mapOf("/a" to "cloud")
        val rows =
            listOf(
                Row(UP, LAST_WRITER_WINS, older, mine, mine),
                Row(UP, KEEP_BOTH, gone(a), mine, mine),
                Row(UP, LAST_WRITER_WINS, gone(a), mine, mine),
                Row(UP, LAST_WRITER_WINS, gone(a, 60), mine, mine),
                Row(DOWN, KEEP_BOTH, older, keptBoth, theirs),
                Row(DOWN, LAST_WRITER_WINS, newer, theirs, theirs),
                Row(DOWN, LAST_WRITER_WINS, gone(a, 60 * 24 * 30), emptyMap(), emptyMap()),
            )
        for (row in rows) {
            each(a, policies = listOf(row.policy)) {
                edit("/a", "mine")
                val pass = pass(row.direction, row.change)
                assertEquals(row.here to row.cloud, copies() to cloudCopies(), "${row.direction}, ${row.change}")
                assertEquals(1 to emptyList(), pass.conflicts to pass.warnings)
            }
        }
    }

    @Test
    fun `a file new on both sides with other content waits like an edited one`() =
        each {
            edit("/a", "mine")
            assertEquals(emptyList(), pass(UP, older).let { it.sent + it.fetched })
            edit("/a", "mine, later", EDITED_LATER)
            assertEquals(emptyList(), pass(UP).sent)
            pass(BOTH)
            assertEquals(mapOf("/a" to "cloud", "/a.copy" to "mine, later"), copies())
        }

    @Test
    fun `a file deleted here and changed in the cloud stays there and comes back with a normal sync`() =
        each(a, policies = all) {
            delete("/a")
            for (pass in listOf(pass(UP, older, how = How(deletes = true)), pass(UP, how = How(deletes = true)))) assertEquals(emptyList(), pass.sent + pass.fetched)
            pass(BOTH)
            assertEquals(mapOf("/a" to "cloud"), here())
        }

    @Test
    fun `an edit of a file deleted in the cloud survives download-only passes and is sent by the next normal sync`() =
        each(a, policies = all) {
            edit("/a", "mine")
            for (delta in listOf(listOf(gone(a)), emptyList(), listOf(gone(a)))) assertEquals(emptyList(), pass(DOWN, *delta.toTypedArray()).sent)
            assertEquals(waiting, here())
            assertEquals(listOf("up /a"), pass(BOTH).sent)
        }

    @Test
    fun `a delete newer than the edit stays the winner while it waits for the normal sync`() =
        each(a, policies = listOf(LAST_WRITER_WINS)) {
            edit("/a", "mine")
            for (delta in listOf(listOf(gone(a, 60 * 24 * 30)), emptyList())) assertEquals(emptyList(), pass(UP, *delta.toTypedArray()).sent)
            assertEquals(waiting, here())
            pass(BOTH)
            assertEquals(emptyMap(), here())
        }

    @Test
    fun `a sent file keeps no mark of the delete it outlived`() =
        each(a, policies = all) {
            edit("/a", "mine")
            pass(DOWN, gone(a))
            pass(BOTH)
            assertEquals(null, db.pendingLocalMarkAt("/a"))
            repeat(2) { pass(BOTH) }
            assertEquals(waiting, here())
        }

    @Test
    fun `a failed upload of an edit keeps the mark, and the next pass sends it`() =
        each(a) {
            edit("/a", "mine")
            pass(DOWN, gone(a))
            assertEquals(1, pass(BOTH) { it.uploadFailCount = 1 }.failed)
            assertEquals(1, pass(BOTH).conflicts)
            assertEquals(waiting, cloudFiles())
        }

    @Test
    fun `a delete mark goes only to the row of the deleted item`() {
        val other = file("/a", "another", 90, id = "id-other")
        for (delta in listOf(listOf(gone(a), other), listOf(other, gone(a)))) {
            each(a) {
                edit("/a", "mine")
                pass(DOWN, *delta.toTypedArray())
                assertEquals(null, db.pendingLocalMarkAt("/a"), "$delta")
                repeat(2) { pass(BOTH) }
                assertContains(here().values, "mine")
                assertEquals(emptyList(), pass(BOTH).sent.filter { it.startsWith("del") })
            }
        }
    }

    @Test
    fun `a delete mark does not go to an item that took the path in the same delivery`() =
        each(a, file("/b", "b")) {
            // The merge has given the path to /b's item; the conflict still names the deleted one.
            db.upsertEntry(checkNotNull(db.getEntry("/a")).copy(remoteId = "id-/b"))
            WaitingConflicts(db, log, DOWN, { _, _ -> error("not a waiting download") }, {}).leave(listOf(SyncAction.Conflict("/a", ChangeState.MODIFIED, ChangeState.DELETED, gone(a), KEEP_BOTH)))
            assertEquals(null, db.pendingLocalMarkAt("/a"))
        }

    @Test
    fun `an item renamed to the name of a deleted file that was edited here is not deleted later`() {
        val renamed = file("/a", "b", 90, id = "id-/b")
        for (delta in listOf(listOf(gone(a), renamed), listOf(renamed, gone(a)))) {
            each(a, file("/b", "b")) {
                edit("/a", "mine")
                pass(DOWN, *delta.toTypedArray())
                val sent = List(3) { pass(BOTH).sent }.flatten()
                assertEquals(emptyList(), sent.filter { it.startsWith("del") }, "$delta")
                assertContains(here().values, "mine")
            }
        }
    }

    @Test
    fun `a folder renamed to the name of a deleted one gets no delete mark`() =
        each(folder("/o"), file("/o/y", "y"), folder("/n"), file("/n/x", "x")) {
            edit("/n/x", "mine")
            pass(DOWN, gone(folder("/n")), gone(file("/n/x", "x")), folder("/n", 60, id = "id-/o"), file("/n/y", "y", id = "id-/o/y"))
            assertEquals(false, db.pendingLocalMarks().any { (row, mark) -> row.remoteId == "id-/o" && mark.startsWith("delete") })
            repeat(2) { pass(BOTH) }
            assertContains(here().values, "y")
            assertContains(here().values, "mine")
        }

    @Test
    fun `an item that came back while its path was excluded has no delete mark left`() =
        each(a) {
            edit("/a", "mine")
            pass(DOWN, gone(a))
            exclude = listOf("/a")
            pass(DOWN, file("/a", "old", 90))
            assertEquals(null, db.pendingLocalMarkAt("/a"))
        }

    @Test
    fun `a folder deleted in the cloud with an edited file in it is created again by the normal sync after a download-only pass`() =
        each(folder("/d"), file("/d/x", "x")) {
            edit("/d/x", "mine")
            pass(DOWN, gone(folder("/d")), gone(file("/d/x", "x")))
            pass(DOWN)
            assertEquals(listOf("mkdir /d", "up /d/x"), pass(BOTH).sent)
            pass(BOTH)
            assertEquals(mapOf("/d/x" to "mine"), here())
        }

    @Test
    fun `a write refused in an upload-only pass changes nothing here and waits`() {
        for (before in listOf(listOf(a), emptyList())) {
            each(*before.toTypedArray()) {
                edit("/a", "mine")
                val refused =
                    pass(UP) {
                        it.files["/a"] = "cloud".toByteArray()
                        it.metadataOverride["/a"] = older
                        it.refuseUpload = { _, _, _ -> true }
                    }
                assertEquals(0 to 1, refused.failed to refused.warnings.size)
                assertEquals(waiting, here())
                assertEquals(emptyList(), pass(UP).let { it.sent + it.warnings })
                pass(BOTH)
                assertEquals(keptBoth, copies())
            }
        }
    }

    @Test
    fun `a pass killed after the merge loses no waiting conflict and reports it once`() {
        for (killedAt in listOf(MERGE, PLAN)) {
            for ((direction, change) in listOf(UP to older, DOWN to gone(a))) {
                each(a) {
                    edit("/a", "mine")
                    val passes = listOf(pass(direction, change, killedAt = killedAt), pass(direction, change), pass(direction))
                    assertEquals(1, passes.sumOf { it.warnings.size }, "$killedAt, $direction")
                    assertEquals(1, log.recent().size)
                    assertEquals(emptyList(), passes.flatMap { it.sent + it.fetched })
                    assertEquals(1, pass(BOTH).conflicts)
                }
            }
        }
    }

    @Test
    fun `a waiting conflict is reported once`() {
        for ((direction, change) in listOf(UP to older, DOWN to gone(a))) {
            each(a) {
                edit("/a", "mine")
                val first = pass(direction, change)
                assertContains(first.warnings.single(), "delete")
                assertEquals(listOf("WAITING"), log.recent().map { it.policy })
                repeat(3) {
                    val again = pass(direction)
                    assertEquals(emptyList(), again.warnings)
                    assertEquals(0 to 0, again.conflicts to again.failed)
                }
                assertEquals(1, log.recent().size)
            }
        }
    }

    @Test
    fun `a new cloud version of a waiting file is reported again`() =
        each(a) {
            edit("/a", "mine")
            pass(UP, older)
            assertEquals(1, pass(UP, file("/a", "cloud, later", 120)).warnings.size)
            pass(BOTH)
            assertEquals(mapOf("/a" to "cloud, later", "/a.copy" to "mine"), copies())
        }

    @Test
    fun `apply after a refresh follows the same rule, also for a delete`() {
        for ((direction, change) in listOf(UP to older, DOWN to gone(a))) {
            each(a) {
                edit("/a", "mine")
                pass(BOTH, change, how = How(refresh = true))
                val applied = listOf(pass(direction, how = How(apply = true)), pass(direction, how = How(apply = true)))
                assertEquals(listOf(1, 0), applied.map { it.warnings.size }, "$direction")
                assertEquals(emptyList(), applied.flatMap { it.sent + it.fetched })
                assertEquals(1, pass(BOTH).conflicts)
            }
        }
    }

    @Test
    fun `a refresh does not lose a delete of a file that was edited here`() =
        each(a) {
            edit("/a", "mine")
            pass(BOTH, gone(a), how = How(refresh = true))
            assertEquals(1, pass(BOTH, how = How(apply = true)).conflicts)
            assertEquals(waiting, cloudFiles())
            repeat(2) { pass(BOTH) }
            assertEquals(waiting, here())
        }

    @Test
    fun `--propagate-deletes deletes nothing in the cloud that was changed there`() {
        val d = folder("/d")
        for (added in listOf(file("/d/new", "new", 60), folder("/d/sub", 60))) {
            each(d, file("/d/x", "x"), policies = all) {
                delete("/d")
                val sent = pass(UP, folder("/d", 60), added, how = How(deletes = true)).sent + pass(UP, how = How(deletes = true)).sent + pass(UP, how = How(deletes = true)).sent
                assertEquals(listOf("del /d/x"), sent, "$added")
                assertEquals(emptyMap(), here())
                pass(BOTH)
                assertEquals(true, Files.isDirectory(root.resolve("d")), "the folder is back")
            }
        }
    }

    @Test
    fun `what was deleted here never wins as the newer version`() {
        for (direction in listOf(BOTH, DOWN)) {
            each(folder("/d"), file("/d/x", "x"), policies = all) {
                delete("/d")
                val pass = pass(direction, folder("/d", 60), file("/d/new", "new", 60))
                assertEquals(0, pass.failed)
                assertEquals(emptyList(), pass.sent.filterNot { it.startsWith("del") }, "$direction")
                assertContains(here().keys, "/d/new")
            }
        }
    }

    @Test
    fun `a delete that waits has used up none of its attempts`() =
        each(a) {
            maxAttempts = 1
            edit("/a", "mine")
            pass(DOWN, gone(a))
            assertEquals(1, pass(BOTH).conflicts)
        }

    @Test
    fun `a dry run reports a waiting conflict and writes nothing to the conflict log`() =
        each(a) {
            edit("/a", "mine")
            assertEquals(1, pass(UP, older, how = How(dryRun = true)).warnings.size)
            assertEquals(emptyList(), log.recent())
        }

    @Test
    fun `a waiting ignore file does not stop an upload-only pass`() {
        val rules = file("/.unidrive.ignore", "*.old")
        each(policies = all) {
            ignore = IgnoreSettings()
            pass(BOTH, rules)
            edit("/.unidrive.ignore", "*.mine")
            pass(UP, file(rules.path, "*.theirs", 60 * 24 * 30))
            edit("/new", "new")
            edit("/not.mine", "ignored here")
            assertEquals(listOf("up /new"), pass(UP).sent)
        }
    }

    @Test
    fun `a waiting ignore file does not stop a download-only pass`() {
        val rules = file("/.unidrive.ignore", "*.old")
        for ((change, policies) in listOf(file(rules.path, "*.theirs", 60) to listOf(KEEP_BOTH), gone(rules) to all)) {
            each(policies = policies) {
                ignore = IgnoreSettings()
                pass(BOTH, rules)
                edit("/.unidrive.ignore", "*.mine")
                pass(DOWN, change)
                assertEquals(listOf("/new"), pass(DOWN, file("/new", "new", 60)).fetched, "$change")
            }
        }
    }

    @Test
    fun `a waiting conflict is counted in every pass, also in a dry run`() {
        for ((direction, change) in listOf(UP to older, DOWN to gone(a))) {
            each(a, file("/b", "b")) {
                edit("/a", "mine")
                assertEquals(1, pass(direction, change, how = How(dryRun = true)).counts["waiting"])
                assertEquals(listOf(1, 1), listOf(pass(direction, change), pass(direction)).map { it.counts["waiting"] })
                edit("/new", "new")
                assertEquals(1, pass(direction).counts["waiting"], "beside other work")
                assertEquals(null, pass(BOTH).counts["waiting"])
            }
        }
    }

    @Test
    fun `a waiting conflict is counted in a refresh that leaves transfers for later`() =
        each(a) {
            edit("/a", "mine")
            edit("/new", "new")
            val refresh = pass(UP, older, how = How(refresh = true))
            assertEquals(emptyList(), refresh.sent)
            assertEquals(1, refresh.counts["waiting"], "${refresh.counts}")
        }

    @Test
    fun `a file that was deleted here is not counted as waiting`() =
        each(a) {
            delete("/a")
            assertEquals(listOf(null, null), listOf(pass(UP, older), pass(UP)).map { it.counts["waiting"] })
        }

    @Test
    fun `the count from the rows finds a waiting conflict and no other file`() {
        fun OneWayMirror.count() = WaitingConflictCount(db, root).also { counted -> db.getAllEntries().forEach(counted::add) }.count
        val b = file("/b", "b")
        for ((direction, change) in listOf(UP to older, DOWN to gone(a))) {
            each(a, b, file("/c", "c")) {
                edit("/a", "mine")
                assertEquals(0, count(), "an edit that nothing holds up")
                pass(direction, change, file("/b", "b2", 60), file("/new", "new", 60))
                assertEquals(1, count(), "$direction")
                pass(BOTH)
                assertEquals(0, count())
            }
        }
        each(b) {
            delete("/b")
            pass(UP, file("/b", "b2", 60))
            assertEquals(0, count(), "deleted here")
        }
    }
}
