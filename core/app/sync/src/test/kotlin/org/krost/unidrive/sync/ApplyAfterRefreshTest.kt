package org.krost.unidrive.sync

import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.ProviderException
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
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * #1752: a `refresh` leaves its cursor to the next `apply`. The gather stores that cursor page by page, long before its
 * changes are in state.db: `apply` may move the delta cursor to it only when the refresh ran to its end.
 */
class ApplyAfterRefreshTest {
    // Stands in for a process that dies: an Error passes every `catch (e: Exception)` of the engine.
    private class ProcessDied : Error("simulated process death")

    private lateinit var root: Path
    private lateinit var db: StateDatabase
    private lateinit var provider: FakeCloudProvider

    @BeforeTest
    fun setUp() {
        root = TestScratch.directory("interrupted-pass")
        db = StateDatabase(TestScratch.directory("interrupted-pass-db").resolve("state.db")).also { it.initialize() }
        provider = FakeCloudProvider()
    }

    @AfterTest
    fun tearDown() = db.close()

    private fun engine(
        reporter: ProgressReporter = ProgressReporter.Silent,
    ) = SyncEngine(
        provider = provider,
        db = db,
        syncRoot = root,
        conflictPolicy = ConflictPolicy.KEEP_BOTH,
        reporter = reporter,
    )

    // onActionCount is the first report after the merge and before any action runs.
    private val diesAfterTheMerge =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onActionCount(
                total: Int,
                preFilterTotal: Int,
                filterReason: String?,
            ) = throw ProcessDied()
        }

    // onReconcileProgress comes after the gather, which has stored the pending cursor, and before the merge.
    private val diesBeforeTheMerge =
        object : ProgressReporter by ProgressReporter.Silent {
            override fun onReconcileProgress(
                processed: Int,
                total: Int,
            ) = throw ProcessDied()
        }

    private fun file(
        path: String,
        content: String,
        version: Int = 1,
        id: String = "id-$path",
        token: String? = null,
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
            version = token,
        )
    }

    private fun deliver(
        cursor: String,
        vararg items: CloudItem,
    ) {
        provider.deltaItems = items.toList()
        provider.deltaCursor = cursor
    }

    private fun edit(
        name: String,
        content: String,
    ) {
        Files.writeString(root.resolve(name), content)
        Files.setLastModifiedTime(root.resolve(name), FileTime.from(Instant.now().plusSeconds(3600)))
    }

    private fun tree(): Map<String, String> =
        Files.walk(root).use { s ->
            s.filter { it.isRegularFile() }.toList().associate {
                it.relativeTo(root).toString().replace('\\', '/').replace(Regex("\\d{8}T\\d{6}"), "STAMP") to it.readText()
            }
        }.toSortedMap()

    private suspend fun assertEditKeepsTheCloudVersion(
        what: String,
        interrupted: suspend () -> Unit,
    ) {
        interrupted()
        provider.duringDelta = null
        engine().syncOnce(skipRemoteGather = true)
        // The provider delivers what follows the cursor it is asked for.
        val lost = db.getSyncState("delta_cursor") != "cursor-1"
        provider.deltaPages = emptyList()
        if (lost) deliver("cursor-3") else deliver("cursor-3", bTwo)
        edit("b", "my own edit of b1")
        engine().syncOnce()
        engine().syncOnce()
        assertEquals("b2", String(provider.files.getValue("/b")), "$what: the newer cloud version is not overwritten")
        assertEquals(mapOf("b" to "b2", "b.conflict-local-STAMP" to "my own edit of b1"), tree(), what)
    }

    private lateinit var bTwo: CloudItem

    private suspend fun bChangedInTheCloud(token: Boolean = false) {
        deliver("cursor-1", file("/b", "b1", token = "t1".takeIf { token }))
        engine().syncOnce()
        bTwo = file("/b", "b2", 2, token = "t2".takeIf { token })
        if (token) provider.metadataOverride["/b"] = bTwo
        deliver("cursor-2", bTwo)
    }

    @Test
    fun `apply after a refresh killed before its merge does not lose the change`() =
        runTest {
            bChangedInTheCloud()
            assertEditKeepsTheCloudVersion("refresh killed") {
                assertFailsWith<ProcessDied> { engine(reporter = diesBeforeTheMerge).syncOnce(skipTransfers = true) }
            }
        }

    @Test
    fun `apply after a refresh whose listing failed on its second page does not lose the change`() =
        runTest {
            bChangedInTheCloud()
            assertEditKeepsTheCloudVersion("listing failed") {
                provider.deltaPages = listOf(listOf(bTwo) to "page-1", listOf(bTwo) to "cursor-2")
                var calls = 0
                provider.duringDelta = { if (++calls == 2) throw ProviderException("Network timeout on delta") }
                assertFailsWith<ProviderException> { engine().syncOnce(skipTransfers = true) }
            }
        }

    @Test
    fun `apply after a killed refresh keeps the newer version of a provider that checks a write token`() =
        runTest {
            bChangedInTheCloud(token = true)
            assertEditKeepsTheCloudVersion("refresh killed, token") {
                assertFailsWith<ProcessDied> { engine(reporter = diesBeforeTheMerge).syncOnce(skipTransfers = true) }
            }
        }

    private suspend fun refresh(reporter: ProgressReporter = ProgressReporter.Silent) = engine(reporter = reporter).syncOnce(skipTransfers = true)

    private suspend fun apply() = engine().syncOnce(skipRemoteGather = true)

    private fun cursor() = db.getSyncState("delta_cursor")

    @Test
    fun `apply after a complete refresh promotes its cursor and brings the content`() =
        runTest {
            bChangedInTheCloud()
            refresh()
            assertEquals("cursor-1", cursor(), "the refresh leaves the cursor to apply")
            apply()

            assertEquals("cursor-2", cursor())
            assertEquals(mapOf("b" to "b2"), tree())
        }

    @Test
    fun `a refresh that finds nothing moves the cursor, and apply leaves it there`() =
        runTest {
            bChangedInTheCloud()
            engine().syncOnce()
            deliver("cursor-3")
            refresh()
            apply()

            assertEquals("cursor-3", cursor())
        }

    @Test
    fun `apply after a refresh killed between two merge transactions does not move the cursor`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"), file("/b", "b1"))
            engine().syncOnce()
            deliver("cursor-2", file("/a", "a2", 2), file("/b", "b2", 2))
            val engine = engine()
            engine.mirrorMerge.chunkRows = 1
            engine.mirrorMerge.holdMs = 0
            engine.mirrorMerge.afterCommit = { throw ProcessDied() }
            assertFailsWith<ProcessDied> { engine.syncOnce(skipTransfers = true) }
            apply()

            assertEquals("cursor-1", cursor())
            engine().syncOnce()
            assertEquals(mapOf("a" to "a2", "b" to "b2"), tree(), "the rest is delivered again")
            assertEquals(emptyList(), provider.uploadedPaths.toList())
        }

    @Test
    fun `apply after a refresh killed before its actions does not lose a delete`() =
        runTest {
            deliver("cursor-1", file("/a", "a1"), file("/b", "b1"), file("/c", "c1"))
            engine().syncOnce()
            deliver("cursor-2", file("/b", "b1").copy(deleted = true))
            assertFailsWith<ProcessDied> { refresh(diesAfterTheMerge) }
            apply()

            assertEquals("cursor-1", cursor())
            engine().syncOnce()
            assertEquals(mapOf("a" to "a1", "c" to "c1"), tree())
        }

    @Test
    fun `apply does not take the cursor of a refresh that died after a complete one`() =
        runTest {
            bChangedInTheCloud()
            refresh()
            deliver("cursor-3", file("/b", "b3", 3))
            assertFailsWith<ProcessDied> { refresh(diesBeforeTheMerge) }
            apply()

            assertEquals("cursor-1", cursor())
            engine().syncOnce()
            assertEquals(mapOf("b" to "b3"), tree())
        }

    @Test
    fun `apply leaves the cursor that a pass holds back for its deferred deletes`() =
        runTest {
            val many = (1..60).map { file("/f$it", "f$it") }
            deliver("cursor-1", file("/a", "a1"), *many.toTypedArray())
            engine().syncOnce()
            for (refresh in listOf(false, true)) {
                deliver("cursor-2", file("/a", "a2", 2), *many.map { it.copy(deleted = true) }.toTypedArray())
                engine().syncOnce(reason = SyncReason.WATCH_POLL, skipTransfers = refresh)
                assertEquals("cursor-1", cursor(), "the pass holds it")
                apply()

                assertEquals("cursor-1", cursor(), "refresh=$refresh")
            }
        }

    @Test
    fun `a state db from before the check gets the changes of its last refresh again`() =
        runTest {
            bChangedInTheCloud()
            refresh()
            db.setSyncState("refreshed_cursor", "")
            apply()

            assertEquals("cursor-1", cursor())
            assertEquals(mapOf("b" to "b2"), tree(), "apply still brings the content")
            engine().syncOnce()
            assertEquals("cursor-2", cursor())
            assertEquals(mapOf("b" to "b2"), tree())
            assertEquals(emptyList(), provider.uploadedPaths.toList())
        }
}
