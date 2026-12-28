package org.krost.unidrive.hydration

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ScanContext
import org.krost.unidrive.sync.EnumerateResult
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.testing.TestScratch
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * gkrost/unidrive-cli#1597: an enumeration whose listing began before a folder rename applied through the mount was merged after
 * it and moved the folder back to its old name ("rename seen in the cloud: folder /tree-new -> /tree-old"), though the cloud held
 * the new one. On localfs, whose ids are paths, the next listing then saw the new name as new items and reaped the rows the stale
 * pass had moved back: the renamed subtree was deleted and re-created in the view, which a client turns into deletes.
 *
 * The sequence of the issue, replayed: a first listing tracks `/tree-old`; a second listing reads the cloud and is held there;
 * the mount renames `/tree-old` to `/tree-new`; the held listing is merged; then a listing begun after the rename runs.
 *
 * Invariants (one test each):
 * - the engine's view keeps the folder at the name the mount gave it;
 * - it keeps every row below the folder there too;
 * - the stale listing reports no rename in the cloud and tells the view nothing about the renamed tree;
 * - neither the stale listing nor the next one reaps a row of the renamed tree (the rows are the same rows: a pin survives);
 * - the same holds for a provider whose ids stay with the item (OneDrive, Internxt);
 * - a listing begun after the mount rename still applies a rename the cloud made since;
 * - the mount's move of a folder is stamped on the folder's row as the engine's own change (what the merge compares with).
 */
class StaleListingAfterMountRenameTest {
    private lateinit var tmp: Path
    private lateinit var db: StateDatabase
    private val appender = ListAppender<ILoggingEvent>()
    private val rootLogger = LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME) as Logger

    @BeforeTest
    fun setUp() {
        tmp = TestScratch.directory("unidrive-1597-stale-listing")
        Files.createDirectories(tmp.resolve("root"))
        db = StateDatabase(tmp.resolve("state.db"))
        db.initialize()
        appender.start()
        rootLogger.addAppender(appender)
    }

    @AfterTest
    fun tearDown() {
        rootLogger.detachAppender(appender)
        appender.stop()
        db.close()
        tmp.toFile().deleteRecursively()
    }

    /**
     * A provider whose every delta is a full listing of what it holds at the moment the listing reads it. With [gated] set, the
     * listing reads the cloud, then waits for the gate before it returns: what it returns predates whatever happens meanwhile.
     * [idsArePaths]: localfs, whose id is the path (a move gives the item the new path as id); otherwise the id stays.
     */
    private class ListingProvider(
        private val idsArePaths: Boolean,
        private val inner: FakeCloudProvider = FakeCloudProvider(),
    ) : CloudProvider by inner {
        var items: List<CloudItem> = emptyList()
        var gated = false
        val listed = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        private var listings = 0

        override val deltaIsFullListing: Boolean get() = true

        override suspend fun delta(
            cursor: String?,
            onPageProgress: ((itemsSoFar: Int) -> Unit)?,
            scanContext: ScanContext?,
        ): DeltaPage {
            val snapshot = items
            if (gated) {
                gated = false
                listed.complete(Unit)
                gate.await()
            }
            return DeltaPage(items = snapshot, cursor = "c${++listings}", hasMore = false)
        }

        override suspend fun move(
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem {
            items = items.map { if (it.path == fromPath || it.path.startsWith("$fromPath/")) relocated(it, toPath + it.path.removePrefix(fromPath)) else it }
            return items.first { it.path == toPath }
        }

        override suspend fun moveById(
            remoteId: String,
            fromPath: String,
            toPath: String,
            ifMatchETag: String?,
        ): CloudItem = move(fromPath, toPath, ifMatchETag)

        private fun relocated(
            item: CloudItem,
            path: String,
        ) = item.copy(path = path, name = path.substringAfterLast('/'), id = if (idsArePaths) path else item.id)
    }

    private fun item(
        id: String,
        path: String,
        folder: Boolean = false,
    ) = CloudItem(
        id = id,
        name = path.substringAfterLast('/'),
        path = path,
        size = if (folder) 0 else 7,
        isFolder = folder,
        modified = Instant.parse("2026-12-18T09:00:00Z"),
        created = null,
        hash = if (folder) null else "h-$id",
        mimeType = null,
    )

    private val children = listOf("/a.txt", "/b.txt", "/sub", "/sub/c.txt")

    private fun tree(
        root: String,
        idsArePaths: Boolean,
    ): List<CloudItem> {
        fun id(rel: String) = if (idsArePaths) root + rel else "id$rel"
        return listOf(item(if (idsArePaths) root else "id-tree", root, folder = true), item(if (idsArePaths) "/keep.txt" else "id-keep", "/keep.txt")) +
            children.map { item(id(it), root + it, folder = it == "/sub") }
    }

    private class Run(
        val stale: EnumerateResult,
        val next: EnumerateResult,
        val changedByStale: Set<String>,
        // The log lines of the stale listing alone, and the tree's alive paths as it left them (before the next listing).
        val staleLog: List<String>,
        val aliveAfterStale: Set<String>,
        val idsAfterStale: Map<String, String?>,
    )

    /**
     * The issue's sequence: track `/tree-old`, pin one file in it, hold a listing after it read the cloud, rename `/tree-old` to
     * `/tree-new` through the mount, let the held listing merge, then run one listing begun after the rename.
     */
    private suspend fun kotlinx.coroutines.test.TestScope.replay(idsArePaths: Boolean): Run {
        val provider = ListingProvider(idsArePaths).apply { items = tree("/tree-old", idsArePaths) }
        val changed = mutableSetOf<String>()
        var recording = false
        val host =
            testHost(
                provider = provider,
                db = db,
                syncRoot = tmp.resolve("root"),
                cacheRoot = tmp.resolve("cache"),
                viewInvalidationSink = { paths, _, _ -> if (recording) changed += paths },
            )
        assertTrue(host.mount.enumerateRemoteIntoState(reset = false).ok)
        assertNotNull(db.getEntry("/tree-old/sub/c.txt"), "the first listing tracked the tree")
        db.upsertEntry(db.getEntry("/tree-old/a.txt")!!.copy(isPinned = true))

        provider.gated = true
        recording = true
        val held = async { host.mount.enumerateRemoteIntoState(reset = false) }
        provider.listed.await()
        host.mount.renameRemote("/tree-old", "/tree-new")
        appender.list.clear()
        provider.gate.complete(Unit)
        val stale = held.await()
        recording = false
        val staleLog = appender.list.map { it.formattedMessage }
        val aliveAfterStale = (listOf("/tree-old", "/tree-new").flatMap { root -> listOf(root) + children.map { root + it } } + "/keep.txt").filter { alive(it) != null }.toSet()

        val idsAfterStale = aliveAfterStale.associateWith { alive(it)?.remoteId }

        val next = host.mount.enumerateRemoteIntoState(reset = false)
        return Run(stale, next, changed.toSet(), staleLog, aliveAfterStale, idsAfterStale)
    }

    private fun alive(path: String): SyncEntry? = db.getEntry(path)?.takeIf { it.status.name == "EXISTS" }

    @Test
    fun `a listing begun before a folder rename through the mount keeps the folder at its new name`() =
        runTest {
            val run = replay(idsArePaths = true)

            assertTrue(run.stale.ok)
            assertTrue("/tree-new" in run.aliveAfterStale, "the view keeps the name the mount gave the folder: ${run.aliveAfterStale}")
            assertTrue("/tree-old" !in run.aliveAfterStale, "the old name is not written back: ${run.aliveAfterStale}")
            assertNotNull(alive("/tree-new"), "and the next listing keeps it")
        }

    @Test
    fun `a listing begun before a folder rename through the mount keeps every row below it at the new name`() =
        runTest {
            val run = replay(idsArePaths = true)

            for (rel in children) {
                assertTrue("/tree-new$rel" in run.aliveAfterStale, "/tree-new$rel stays: ${run.aliveAfterStale}")
                assertTrue("/tree-old$rel" !in run.aliveAfterStale, "/tree-old$rel is not written back: ${run.aliveAfterStale}")
            }
            assertTrue("/keep.txt" in run.aliveAfterStale, "the rest of the drive is untouched")
        }

    @Test
    fun `a listing begun before a folder rename through the mount reports no rename in the cloud and leaves the renamed tree out of the view's changes`() =
        runTest {
            val run = replay(idsArePaths = true)

            assertTrue(run.staleLog.none { it.startsWith("rename seen in the cloud") }, run.staleLog.joinToString("\n"))
            assertTrue(
                run.changedByStale.none { it.startsWith("/tree-old") || it.startsWith("/tree-new") },
                "the stale listing told the view: ${run.changedByStale}",
            )
        }

    @Test
    fun `no row of a folder renamed through the mount is reaped, by the stale listing or by the next one`() =
        runTest {
            val run = replay(idsArePaths = true)

            assertEquals(0, run.stale.reaped, "the stale listing reaped rows")
            assertEquals(0, run.next.reaped, "the listing after it reaped rows")
            assertEquals(true, alive("/tree-new/a.txt")?.isPinned, "the row is the same row, not one deleted and re-created")
            for (rel in children) assertNotNull(alive("/tree-new$rel"), "/tree-new$rel is alive after the next listing")
        }

    // gkrost/universal-drive-core#1599: the mount's move gave the rows the keys of their new paths; the stale listing, which still
    // names the old keys, neither moves them back nor reaps them.
    @Test
    fun `a listing begun before a folder rename through the mount on a path-keyed drive leaves the rows their new keys`() =
        runTest {
            val run = replay(idsArePaths = true)

            assertEquals("/tree-new", run.idsAfterStale["/tree-new"])
            for (rel in children) assertEquals("/tree-new$rel", run.idsAfterStale["/tree-new$rel"], "/tree-new$rel")
            assertEquals(0, run.stale.reaped + run.next.reaped)
        }

    @Test
    fun `a provider whose ids stay with the item also keeps the folder and its rows at the new name`() =
        runTest {
            val run = replay(idsArePaths = false)

            assertTrue("/tree-new" in run.aliveAfterStale && "/tree-old" !in run.aliveAfterStale, "${run.aliveAfterStale}")
            for (rel in children) assertTrue("/tree-new$rel" in run.aliveAfterStale, "/tree-new$rel after the stale listing")
            for (rel in children) assertEquals("id$rel", alive("/tree-new$rel")?.remoteId, "/tree-new$rel")
            assertEquals(0, run.stale.reaped + run.next.reaped)
        }

    @Test
    fun `a listing begun after a folder rename through the mount still applies a rename the cloud made since`() =
        runTest {
            val provider = ListingProvider(idsArePaths = false).apply { items = tree("/tree-old", idsArePaths = false) }
            val host = testHost(provider = provider, db = db, syncRoot = tmp.resolve("root"), cacheRoot = tmp.resolve("cache"))
            assertTrue(host.mount.enumerateRemoteIntoState(reset = false).ok)
            host.mount.renameRemote("/tree-old", "/tree-new")
            // The mount's rename a second before the next listing begins (no clock in this test may put both in one millisecond).
            db.getEntry("/tree-new")?.let { db.upsertEntry(it.copy(changedAtMs = it.changedAtMs?.minus(1_000))) }

            // Another device renames the folder in the cloud; the listing that sees it began after the mount's rename.
            provider.items = provider.items.map { if (it.path.startsWith("/tree-new")) it.copy(path = "/tree-other" + it.path.removePrefix("/tree-new"), name = if (it.path == "/tree-new") "tree-other" else it.name) else it }
            assertTrue(host.mount.enumerateRemoteIntoState(reset = false).ok)

            assertNotNull(alive("/tree-other/sub/c.txt"), "the cloud's later rename is applied")
            assertNull(alive("/tree-new"))
        }

    @Test
    fun `a folder rename through the mount stamps the moved folder row as a local change, at the time of the move`() =
        runTest {
            val provider = ListingProvider(idsArePaths = true).apply { items = tree("/tree-old", idsArePaths = true) }
            val host = testHost(provider = provider, db = db, syncRoot = tmp.resolve("root"), cacheRoot = tmp.resolve("cache"))
            assertTrue(host.mount.enumerateRemoteIntoState(reset = false).ok)
            val before = Instant.now().toEpochMilli()

            host.mount.renameRemote("/tree-old", "/tree-new")

            val row = assertNotNull(alive("/tree-new"))
            assertEquals("local", row.changedBy)
            assertTrue((row.changedAtMs ?: 0) >= before, "stamped at the move: ${row.changedAtMs} < $before")
        }
}
