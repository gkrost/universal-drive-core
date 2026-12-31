package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.ConflictPolicy
import org.krost.unidrive.testing.TestScratch
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.io.path.relativeTo
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * #1715: the mirror merges a large listing in several transactions, so a process can die with a part of it committed. The
 * delta cursor moves only at the end of a pass, so the next pass is delivered the same changes again: it must end where
 * an undisturbed pass ends. Every test runs with one row per transaction, so that every boundary between two rows is a crash point.
 *
 * Dying after the LAST transaction of a `swaps` scenario is not compared: an undisturbed pass does not follow those yet (#1753), the
 * pass after a killed one does (LocalMoveRecoveryTest).
 */
class MirrorMergeCrashTest {
    private val worlds = mutableListOf<World>()

    @AfterTest
    fun tearDown() = worlds.forEach { it.db.close() }

    private class ProcessDied : Error("simulated process death")

    private class World(
        val streaming: Boolean,
    ) {
        val root: Path = TestScratch.directory("merge-crash")
        val db = StateDatabase(TestScratch.directory("merge-crash-db").resolve("state.db")).also { it.initialize() }
        val provider = FakeCloudProvider()

        fun engine(chunk: Int = 1) =
            SyncEngine(
                provider = provider,
                db = db,
                syncRoot = root,
                conflictPolicy = ConflictPolicy.KEEP_BOTH,
                reporter = ProgressReporter.Silent,
                streamingReconciliation = streaming,
            ).also {
                it.mirrorMerge.chunkRows = chunk
                it.mirrorMerge.holdMs = 0
            }

        fun deliver(
            cursor: String,
            vararg items: CloudItem,
        ) {
            provider.deltaItems = items.toList()
            provider.deltaCursor = cursor
        }

        fun file(
            path: String,
            content: String,
            version: Int = 1,
            id: String = "id-$path",
        ): CloudItem {
            provider.files[path] = content.toByteArray()
            return CloudItem(
                id = id,
                name = path.substringAfterLast('/'),
                path = path,
                size = content.length.toLong(),
                isFolder = false,
                modified = Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version * 60L),
                created = Instant.parse("2026-03-28T10:00:00Z"),
                hash = "hash-$content",
                mimeType = null,
            )
        }

        fun folder(
            path: String,
            id: String = "id-$path",
        ) = CloudItem(id, path.substringAfterLast('/'), path, 0, true, null, null, null, null)

        fun gone(path: String) = folder(path).copy(isFolder = false, deleted = true)

        fun write(
            name: String,
            content: String,
        ) {
            val f = root.resolve(name)
            Files.createDirectories(f.parent)
            Files.writeString(f, content)
            Files.setLastModifiedTime(f, FileTime.from(Instant.now().plusSeconds(3600)))
        }

        fun tree(): Map<String, String> =
            Files.walk(root).use { s ->
                s.filter { it != root }.toList().associate { p ->
                    unstamped(p.relativeTo(root).toString().replace('\\', '/')) to
                        if (p.isRegularFile()) p.readText() else "<dir>"
                }
            }.toSortedMap()

        fun sent(): List<List<String>> =
            listOf(
                provider.uploadedPaths.map(::unstamped).sorted(),
                provider.deletedPaths.sorted(),
                provider.movedPaths.map { "$it" },
                provider.createdFolders.sorted(),
            )

        private fun unstamped(path: String) = path.replace(Regex("\\d{8}T\\d{6}"), "STAMP")

        /** The state rows without their times, which two runs never share. */
        fun rows() = db.getAllEntries().map { it.copy(lastSynced = Instant.EPOCH, changedAtMs = null, localMtime = null) }.sortedBy { it.path }
    }

    private class Scenario(
        val name: String,
        val before: World.() -> List<CloudItem>,
        val after: World.() -> List<CloudItem>,
        val local: World.() -> Unit = {},
        val moves: Boolean = false,
        val swaps: Boolean = false,
    )

    private val scenarios =
        listOf(
            Scenario(
                "edited files",
                { listOf(file("/a", "a1"), file("/b", "b1"), file("/c", "c1")) },
                { listOf(file("/a", "a2", 2), file("/b", "b2", 2), file("/c", "c2", 2)) },
            ),
            Scenario(
                "a new tree, children delivered first",
                { listOf(file("/a", "a1")) },
                { listOf(file("/d/e/x", "x1"), folder("/d/e"), folder("/d"), file("/a", "a2", 2)) },
            ),
            Scenario(
                "a deleted file beside edits",
                { listOf(file("/a", "a1"), file("/b", "b1"), file("/c", "c1")) },
                { listOf(gone("/a"), file("/b", "b2", 2), file("/c", "c2", 2)) },
            ),
            Scenario(
                "a stale child listed below a deleted folder",
                { listOf(folder("/d"), file("/d/x", "x1"), file("/a", "a1")) },
                { listOf(gone("/d").copy(isFolder = true), file("/a", "a2", 2), file("/b", "b1"), file("/d/late", "l1").copy(parentId = "id-/d")) },
            ),
            Scenario(
                "a file replaced under a new id",
                { listOf(file("/a", "a1"), file("/b", "b1")) },
                { listOf(file("/a", "a2", 2, "new-a"), file("/b", "b2", 2)) },
            ),
            Scenario(
                "files new on both sides",
                { listOf(file("/q", "q1")) },
                { listOf(file("/a", "cloud a"), file("/b", "cloud b"), file("/q", "q2", 2)) },
                local = { write("a", "mine a"); write("b", "mine b") },
            ),
            Scenario(
                "a file edited on both sides",
                { listOf(file("/a", "a1"), file("/b", "b1")) },
                { listOf(file("/a", "a2", 2), file("/b", "b2", 2)) },
                local = { write("a", "my longer a") },
            ),
            Scenario(
                "a renamed and edited file",
                { listOf(file("/a", "a1"), file("/b", "b1")) },
                { listOf(file("/a2", "a2", 2, "id-/a"), file("/b", "b2", 2)) },
                moves = true,
            ),
            Scenario(
                "a file moved into a new folder",
                { listOf(file("/a", "a1"), file("/b", "b1")) },
                { listOf(folder("/d"), file("/d/a", "a1", 1, "id-/a"), file("/d/new", "n1"), file("/b", "b2", 2)) },
                moves = true,
            ),
            Scenario(
                "a file moved out of a deleted folder",
                { listOf(folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), file("/b", "b1")) },
                { listOf(gone("/o").copy(isFolder = true), file("/x", "x2", 2, "id-/o/x"), gone("/o/y"), file("/b", "b2", 2)) },
                moves = true,
            ),
            Scenario(
                "two files that swap names",
                { listOf(file("/a", "a1"), file("/b", "b11"), file("/c", "c1")) },
                { listOf(file("/a", "b11", 1, "id-/b"), file("/b", "a1", 1, "id-/a"), file("/c", "c2", 2)) },
                moves = true,
                swaps = true,
            ),
            Scenario(
                "three files that trade names in a ring",
                { listOf(file("/a", "a1"), file("/b", "b11"), file("/c", "c111"), file("/q", "q1")) },
                { listOf(file("/a", "c111", 1, "id-/c"), file("/b", "a1", 1, "id-/a"), file("/c", "b11", 1, "id-/b"), file("/q", "q2", 2)) },
                moves = true,
                swaps = true,
            ),
            Scenario(
                "a new folder takes the name of one renamed alone",
                { listOf(folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), file("/q", "q1")) },
                {
                    file("/n/x", "x1")
                    file("/n/y", "y1")
                    listOf(folder("/n", "id-/o"), folder("/o", "new-o"), file("/o/z", "z1"), file("/q", "q2", 2))
                },
                moves = true,
                swaps = true,
            ),
            Scenario(
                "a renamed folder takes the name of a deleted one",
                { listOf(folder("/o"), file("/o/x", "x1"), folder("/n"), file("/n/g", "g1"), file("/q", "q1")) },
                { listOf(gone("/n/g"), gone("/n").copy(isFolder = true), folder("/n", "id-/o"), file("/n/x", "x1", 1, "id-/o/x"), file("/q", "q2", 2)) },
                moves = true,
                swaps = true,
            ),
            Scenario(
                "a renamed folder delivered with its children",
                { listOf(folder("/o"), file("/o/x", "x1"), file("/o/y", "y1")) },
                { listOf(folder("/n", "id-/o"), file("/n/x", "x1", 1, "id-/o/x"), file("/n/y", "y2", 2, "id-/o/y"), file("/n/z", "z1")) },
                moves = true,
            ),
            Scenario(
                "a renamed folder delivered alone",
                { listOf(folder("/o"), file("/o/x", "x1"), file("/o/y", "y1"), file("/q", "q1")) },
                {
                    file("/n/x", "x1")
                    file("/n/y", "y1")
                    listOf(folder("/n", "id-/o"), file("/q", "q2", 2))
                },
                moves = true,
            ),
        )

    /** The world after the first pass, with the second delivery waiting. */
    private suspend fun prepared(
        scenario: Scenario,
        streaming: Boolean = false,
    ): World {
        val w = World(streaming).also(worlds::add)
        w.deliver("cursor-1", *scenario.before(w).toTypedArray())
        w.engine().syncOnce()
        w.deliver("cursor-2", *scenario.after(w).toTypedArray())
        scenario.local(w)
        return w
    }

    /** A pass that dies after transaction [at] of its merge (0: before the first). */
    private suspend fun World.passThatDiesAfter(at: Int) {
        var commits = 0
        val engine = engine()
        if (at == 0) engine.mirrorMerge.clock = { throw ProcessDied() }
        engine.mirrorMerge.afterCommit = { if (++commits == at) throw ProcessDied() }
        assertIs<ProcessDied>(runCatching { engine.syncOnce() }.exceptionOrNull())
        assertEquals("cursor-1", db.getSyncState("delta_cursor"), "the cursor must stay, or the rest is never delivered again")
    }

    private suspend fun World.passWithNothingNew() {
        deliver("cursor-3")
        engine().syncOnce()
    }

    private suspend fun World.commitsOfAPass(each: World.() -> Unit = {}): Int {
        var commits = 0
        val engine = engine()
        engine.mirrorMerge.afterCommit = {
            commits++
            each()
        }
        engine.syncOnce()
        return commits
    }

    @Test
    fun `a pass killed after any chunk is finished by the next one as if it had never stopped`() =
        runTest(timeout = MANY_PASSES_LIMIT) {
            for (scenario in scenarios) {
                for (streaming in listOf(false, true)) {
                    val undisturbed = prepared(scenario, streaming)
                    val commits = undisturbed.commitsOfAPass()
                    undisturbed.passWithNothingNew()
                    assertTrue(commits > 2, "${scenario.name}: the merge runs in chunks")
                    for (at in 0..(if (scenario.swaps) commits - 1 else commits)) {
                        val w = prepared(scenario, streaming)
                        w.passThatDiesAfter(at)
                        w.engine().syncOnce()
                        w.passWithNothingNew()
                        val where = "${scenario.name}, streaming=$streaming, killed after transaction $at of $commits"
                        assertEquals(undisturbed.tree(), w.tree(), where)
                        assertEquals(undisturbed.sent(), w.sent(), "$where: what went to the cloud")
                    }
                }
            }
        }

    @Test
    fun `a row is never committed with the new cloud version as in sync while its file holds the old bytes`() =
        runTest {
            for (scenario in scenarios.filterNot { it.moves }) {
                val w = prepared(scenario)
                w.commitsOfAPass {
                    for (row in db.getAllEntries()) {
                        if (row.isFolder || !row.isHydrated || row.remoteId == null) continue
                        assertEquals(row.remoteHash, "hash-" + root.resolve(row.path.removePrefix("/")).readText(), "${scenario.name}: ${row.path}")
                    }
                }
            }
        }

    /** [before] is synced; the row of /a's item after the merge of [after] must say whether its file here, still the old one, is the cloud's. */
    private suspend fun assertHydratedAfterMerge(
        expected: Boolean,
        before: World.() -> Unit,
        after: World.() -> List<CloudItem>,
    ) {
        for (chunk in listOf(1, 1_000)) {
            val w = World(streaming = false).also(worlds::add)
            w.deliver("cursor-1", w.file("/a", "a1"), w.file("/b", "b1"), w.file("/q", "q1"))
            w.engine().syncOnce()
            w.before()
            w.deliver("cursor-2", *w.after().toTypedArray(), w.file("/q", "q1"))
            val engine = w.engine(chunk)
            var merged: Boolean? = null
            engine.mirrorMerge.afterCommit = { merged = w.db.getEntryByRemoteId("id-/a")?.isHydrated }
            engine.syncOnce()
            assertEquals(expected, merged, "chunk of $chunk")
        }
    }

    @Test
    fun `a renamed and edited file waits for its content also when its new name had a file that reads the same`() =
        runTest { assertHydratedAfterMerge(false, {}) { listOf(file("/b", "b1", id = "id-/a"), file("/c", "b1", id = "id-/b")) } }

    @Test
    fun `a renamed and edited file waits for its content also when the file that had its new name waits as well`() =
        runTest {
            assertHydratedAfterMerge(false, { db.upsertEntry(checkNotNull(db.getEntry("/b")).copy(isHydrated = false)) }) {
                listOf(file("/b", "a2", 2, id = "id-/a"), file("/c", "b1", id = "id-/b"))
            }
        }

    @Test
    fun `guard - a renamed file whose content stayed does not wait for it`() =
        runTest { assertHydratedAfterMerge(true, {}) { listOf(file("/b", "a1", 2, id = "id-/a"), file("/c", "b1", id = "id-/b")) } }

    @Test
    fun `an edit saved after the crash is kept beside the newer cloud version, not sent over it`() =
        runTest {
            for (at in 0..3) {
                val w = prepared(scenarios.first())
                w.passThatDiesAfter(at)
                w.write("a", "my own a")
                w.write("c", "my own c")
                w.engine().syncOnce()
                w.passWithNothingNew()

                val where = "killed after transaction $at"
                for (name in listOf("a", "b", "c")) assertEquals("${name}2", String(w.provider.files.getValue("/$name")), "$where: /$name in the cloud")
                assertEquals(setOf("a2", "b2", "c2", "my own a", "my own c"), w.tree().values.toSet(), where)
            }
        }

    @Test
    fun `rows that move or replace another row are committed together, after the others`() =
        runTest {
            for (scenario in scenarios.filter { it.moves }) {
                val w = prepared(scenario)
                val before = w.db.getAllEntries().associate { it.remoteId to it.path }
                val moved = mutableListOf<Int>()
                val commits = w.commitsOfAPass { moved += db.getAllEntries().count { row -> before[row.remoteId]?.let { it != row.path } == true } }
                assertEquals(List(commits - 1) { 0 }, moved.dropLast(1), "${scenario.name}: no row moves before the last transaction")
                assertTrue(moved.last() > 0, scenario.name)
            }
        }

    @Test
    fun `the merge in chunks leaves the rows the merge in one transaction leaves`() =
        runTest {
            for (scenario in scenarios) {
                val rows =
                    listOf(1, 2, 1_000).map { chunk ->
                        val w = prepared(scenario)
                        val engine = w.engine(chunk)
                        var merged = emptyList<Any>()
                        engine.mirrorMerge.afterCommit = { merged = w.rows() }
                        engine.syncOnce()
                        merged
                    }
                assertEquals(rows[2], rows[0], "${scenario.name}: one row per chunk")
                assertEquals(rows[2], rows[1], "${scenario.name}: two rows per chunk")
            }
        }

    @Test
    fun `a name with a lone surrogate gets no row from a merge in chunks`() =
        runTest {
            val w = World(streaming = false).also(worlds::add)
            w.deliver("cursor-1", w.file("/a", "a1"), w.file("/bad\uD800", "x"), w.file("/c", "c1"))
            assertTrue(w.commitsOfAPass() > 2)
            assertEquals(listOf("/a", "/c"), w.rows().map { it.path })
        }
}
