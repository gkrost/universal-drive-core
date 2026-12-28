package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.sync.JdbcStateDatabaseConnector
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.StateDatabaseConnector
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.telemetry.HistoryQuery
import org.krost.unidrive.telemetry.TransferHistory
import org.krost.unidrive.telemetry.TransferResult
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * gkrost/unidrive-cli#1346: the upload worker reads the state database before its attempt loop
 * (`followsRenames`, and `followed` via `followRename` on each pass and in the failed-attempt catch).
 * A read that fails there must not escape the worker uncaught: the handle ends with one failed
 * `Completed`, nothing is uploaded at a stale path, and the row stays pending wherever a rename left
 * it — the next start replays it. Treating a failed read as "does not follow renames" would abandon a
 * renamed file at its old path, so the failure ends the upload instead.
 *
 * The injection wraps the database's connection: the `getEntry` statement (`SELECT * FROM
 * alive_entries WHERE path = ?`) throws once the test arms it. The interleaving is driven by the test
 * dispatcher, not by sleeps.
 */
class HydrationUploadStateReadFailureTest {

    /**
     * A drive that keeps its items by path, like Internxt: a create at an occupied path is a collision
     * the provider answers by keeping both. [failFirst] fails the first upload of a path before
     * anything lands, which parks the upload in its retry backoff — the window the test renames in.
     */
    private class PathKeyedDrive : CloudProvider {
        override val allowsDuplicateNames = false
        override val id = "fake-1346"
        override val displayName = "Fake (#1346 state read failure)"
        override var isAuthenticated = true

        val items = linkedMapOf<String, CloudItem>()
        val log = mutableListOf<String>()
        val failFirst = mutableSetOf<String>()
        var beforeFailedUpload: suspend () -> Unit = {}
        private var nextId = 0

        override fun capabilities(): Set<Capability> = setOf(Capability.Delta)
        override suspend fun authenticate() {}
        override suspend fun listChildren(path: String): List<CloudItem> = emptyList()
        override suspend fun getMetadata(path: String): CloudItem =
            items[path] ?: throw ProviderException("Item not found: $path")

        override suspend fun download(remotePath: String, destination: Path): Long = 0L
        override suspend fun downloadById(remoteId: String, remotePath: String, destination: Path): Long = 0L

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            val content = Files.readString(localPath)
            log += "upload:$remotePath(existing=${existingRemoteId ?: "none"})"
            if (failFirst.remove(remotePath)) {
                beforeFailedUpload()
                throw java.io.IOException("first attempt fails before anything lands: $remotePath")
            }
            val landed = CloudItem(
                id = "id-${nextId++}",
                name = remotePath.substringAfterLast('/'),
                path = remotePath,
                size = content.length.toLong(),
                isFolder = false,
                modified = Instant.parse("2026-12-08T07:33:00Z"),
                created = null,
                hash = "h-$content",
                mimeType = null,
            )
            items[landed.path] = landed
            return landed
        }

        override suspend fun delete(remotePath: String, ifMatchETag: String?) {
            log += "delete:$remotePath"
            items.remove(remotePath)
        }

        override suspend fun createFolder(path: String): CloudItem = error("not used")

        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem {
            log += "move:$fromPath->$toPath"
            val moved = (items.remove(fromPath) ?: throw ProviderException("Item not found: $fromPath"))
                .copy(path = toPath, name = toPath.substringAfterLast('/'))
            items[toPath] = moved
            return moved
        }

        override suspend fun moveById(remoteId: String, fromPath: String, toPath: String, ifMatchETag: String?): CloudItem {
            log += "moveById:$remoteId:$fromPath->$toPath"
            val at = items.entries.firstOrNull { it.value.id == remoteId }?.key ?: throw ProviderException("Item not found: $remoteId")
            val moved = items.remove(at)!!.copy(path = toPath, name = toPath.substringAfterLast('/'))
            items[toPath] = moved
            return moved
        }

        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: org.krost.unidrive.ScanContext?): DeltaPage =
            DeltaPage(items = emptyList(), cursor = "cursor", hasMore = false)

        override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
    }

    /**
     * The `getEntry` statement throws [failFrom] calls after [arm] was set. Only that one SQL is
     * intercepted, so writes (the failure stamp, the handle bookkeeping) keep working: exactly the
     * state reads the issue names fail.
     */
    private class GetEntryFailures : StateDatabaseConnector {
        val armed = AtomicBoolean(false)
        val calls = AtomicInteger(0)
        val failFrom = AtomicInteger(1)

        fun arm() {
            calls.set(0)
            armed.set(true)
        }

        fun disarm() {
            armed.set(false)
        }

        override fun open(path: Path?): Connection =
            FailingGetEntryConnection(JdbcStateDatabaseConnector.open(path), this)

        override fun openReadOnly(path: Path): Connection = JdbcStateDatabaseConnector.openReadOnly(path)
    }

    private class FailingGetEntryConnection(
        private val real: Connection,
        private val failures: GetEntryFailures,
    ) : Connection by real {
        override fun prepareStatement(sql: String): PreparedStatement =
            FailingGetEntryStatement(real.prepareStatement(sql), sql, failures)
    }

    private class FailingGetEntryStatement(
        private val real: PreparedStatement,
        sql: String,
        private val failures: GetEntryFailures,
    ) : PreparedStatement by real {
        // StateDatabase.getEntry's statement (the constant lives in StateDatabase as GET_ENTRY_SQL).
        private val isGetEntry = sql.startsWith("SELECT * FROM alive_entries WHERE path = ?")

        override fun executeQuery(): ResultSet {
            if (isGetEntry && failures.armed.get() && failures.calls.incrementAndGet() >= failures.failFrom.get()) {
                throw SQLException("injected getEntry failure (gkrost/unidrive-cli#1346)")
            }
            return real.executeQuery()
        }
    }

    private class Rig(scope: TestScope, history: TransferHistory? = null) {
        val failures = GetEntryFailures()
        val drive = PathKeyedDrive()
        val db = StateDatabase(
            dbPath = TestScratch.directory("unidrive-1346-db").resolve("state.db"),
            inMemory = true,
            connector = failures,
        ).also { it.initialize() }
        val engine = testHost(
            provider = drive,
            db = db,
            syncRoot = TestScratch.directory("unidrive-1346-sync"),
            cacheRoot = TestScratch.directory("unidrive-1346-cache"),
        )
        val impl = HydrationImpl(engine, db, recoveryUploadScope = scope, uploadStallTimeoutMs = 0L, history = history)

        // A file written through the mount: no remote id yet, the cache holds the only copy —
        // the shape whose upload follows renames (archive#610).
        fun seedWritten(path: String, content: String): Path {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = Instant.now().toEpochMilli(),
                    localSize = content.length.toLong(),
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                ),
            )
            val cache = engine.resolveCachePath(path)
            Files.createDirectories(cache.parent)
            Files.writeString(cache, content)
            return cache
        }
    }

    private fun completedOf(events: List<HydrationEvent>, handleId: String): List<HydrationEvent.Completed> =
        events.filterIsInstance<HydrationEvent.Completed>().filter { it.handleId == handleId }

    @Test
    fun `preflight failure records a failed transfer with zero provider attempts`() = runTest {
        val dbPath = TestScratch.directory("upload-history").resolve("history.db")
        TransferHistory.open("test", dbPath).use { history ->
            val rig = Rig(this, history)
            val cache = rig.seedWritten("/f.txt", "content")
            assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok)
            rig.failures.arm()
            advanceUntilIdle()

            assertTrue(rig.drive.log.none { it.startsWith("upload:") })
            assertTrue(history.flush())
            val row = history.openReader().use { it.query(HistoryQuery()).rows.single() }
            assertEquals(TransferResult.FAILED, row.result)
            assertEquals(0, row.attempts)
        }
    }

    @Test
    fun `preflight failure does not stamp a replacement at the submitted path`() = runTest {
        val rig = Rig(this)
        val cache = rig.seedWritten("/f.txt", "content")
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { rig.impl.events.collect { events += it } }
        runCurrent()

        assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok)
        assertEquals(RenameResult.Ok, rig.impl.rename("/f.txt", "/g.txt"))
        rig.seedWritten("/f.txt", "replacement")
        rig.failures.arm()
        advanceUntilIdle()
        collector.cancel()
        rig.failures.disarm()

        assertTrue(rig.drive.log.none { it.startsWith("upload:") })
        assertEquals(false, completedOf(events, "h1").single().ok)
        assertNull(assertNotNull(rig.db.getEntry("/f.txt")).lastErrorAt)
        assertNull(assertNotNull(rig.db.getEntry("/g.txt")).remoteId)
    }

    @Test
    fun `a failed lookup after an attempt does not stamp a replacement at its old path`() = runTest {
        val rig = Rig(this)
        val failUpload = CompletableDeferred<Unit>()
        rig.drive.failFirst += "/f.txt"
        rig.drive.beforeFailedUpload = { failUpload.await() }
        val cache = rig.seedWritten("/f.txt", "content")
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { rig.impl.events.collect { events += it } }
        runCurrent()

        assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok)
        runCurrent()
        assertEquals(listOf("upload:/f.txt(existing=none)"), rig.drive.log)
        assertEquals(RenameResult.Ok, rig.impl.rename("/f.txt", "/g.txt"))
        rig.seedWritten("/f.txt", "replacement")
        rig.failures.arm()
        failUpload.complete(Unit)
        advanceUntilIdle()
        collector.cancel()
        rig.failures.disarm()

        assertEquals(1, rig.drive.log.count { it.startsWith("upload:") })
        assertEquals(false, completedOf(events, "h1").single().ok)
        assertNull(assertNotNull(rig.db.getEntry("/f.txt")).lastErrorAt)
        assertNull(assertNotNull(rig.db.getEntry("/g.txt")).remoteId)
    }

    // The read of the never-uploaded row before the attempt loop (`followsRenames`) fails: the handle
    // ends with exactly one failed Completed, nothing reaches the provider, no exception escapes the
    // worker (runTest fails the test if it did), and the row stays pending for the next start.
    @Test
    fun `a state read failure before the attempt loop ends the handle with one failed Completed and leaves the row pending`() = runTest {
        val rig = Rig(this)
        val cache = rig.seedWritten("/f.txt", "content")
        val completed = mutableListOf<HydrationEvent>()
        val collector = launch { rig.impl.events.collect { completed += it } }
        runCurrent()

        assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok)
        rig.failures.arm() // the worker's first read is the injected one: nothing else reads between submit and worker
        advanceUntilIdle()
        collector.cancel()
        rig.failures.disarm()

        val done = completedOf(completed, "h1")
        assertEquals(1, done.size, "exactly one Completed ends the handle: $completed")
        assertTrue(!done.single().ok, "the Completed reports the failure: $completed")
        assertTrue(rig.drive.log.none { it.startsWith("upload:") }, "nothing reached the provider: ${rig.drive.log}")
        val row = assertNotNull(rig.db.getEntry("/f.txt"), "the row survives at its path")
        assertNull(row.remoteId, "the row stays never-uploaded: the next start replays it")
    }

    // The read at a pass's rename-follow (`followed` → `followRename` → getEntry) fails after a rename
    // moved the row while the upload waited in its retry backoff: the handle ends with exactly one
    // failed Completed, nothing is uploaded at the OLD path (a failed read is never taken for "does
    // not follow renames"), and the row stays pending at its new path for the next start.
    @Test
    fun `a state read failure at a pass's rename-follow ends the handle with one failed Completed and leaves the row pending`() = runTest {
        val rig = Rig(this)
        rig.drive.failFirst += "/f.txt"
        val cache = rig.seedWritten("/f.txt", "content")
        val completed = mutableListOf<HydrationEvent>()
        val collector = launch { rig.impl.events.collect { completed += it } }
        runCurrent()
        launch { assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok) }
        runCurrent()
        assertEquals(1, rig.drive.log.count { it.startsWith("upload:/f.txt") }, "the first attempt ran: ${rig.drive.log}")

        assertEquals(RenameResult.Ok, rig.impl.rename("/f.txt", "/g.txt"), "the rename moves row, cache and upload slot")
        rig.failures.arm() // counting starts after the rename: the pass's rename-follow read is the injected one
        advanceUntilIdle()
        collector.cancel()
        rig.failures.disarm()

        val done = completedOf(completed, "h1")
        assertEquals(1, done.size, "exactly one Completed ends the handle: $completed")
        assertTrue(!done.single().ok, "the Completed reports the failure: $completed")
        assertEquals(1, rig.drive.log.count { it.startsWith("upload:") }, "the failed first attempt is the only provider call: ${rig.drive.log}")
        assertNull(rig.db.getEntry("/f.txt"), "the rename moved the row away")
        val row = assertNotNull(rig.db.getEntry("/g.txt"), "the row stays where the rename put it")
        assertNull(row.remoteId, "the row stays never-uploaded: the next start replays it at the new path")
    }

    // The guard for the fix above: without any read failure, a file renamed while its upload waits is
    // still followed — uploaded at its NEW path, one cloud item, the row there carrying its id.
    @Test
    fun `a file renamed while its upload waits is still uploaded at its new path`() = runTest {
        val rig = Rig(this)
        rig.drive.failFirst += "/f.txt"
        val cache = rig.seedWritten("/f.txt", "content")
        val completed = mutableListOf<HydrationEvent>()
        val collector = launch { rig.impl.events.collect { completed += it } }
        runCurrent()
        launch { assertTrue(rig.impl.openForWrite("c", "h1", "/f.txt", cache) is OpenResult.Ok) }
        runCurrent()
        assertEquals(1, rig.drive.log.count { it.startsWith("upload:/f.txt") }, "the first attempt ran: ${rig.drive.log}")

        assertEquals(RenameResult.Ok, rig.impl.rename("/f.txt", "/g.txt"), "the rename while the upload waits")
        advanceUntilIdle()
        collector.cancel()

        val done = completedOf(completed, "h1")
        assertEquals(1, done.size, "exactly one Completed ends the handle: $completed")
        assertTrue(done.single().ok, "the followed upload completes: $completed")
        assertEquals("/g.txt", done.single().path, "the completion names the path the rename moved the row to: $completed")
        assertEquals(listOf("/g.txt"), rig.drive.items.keys.toList(), "one cloud item, at the new path: ${rig.drive.log}")
        assertNull(rig.db.getEntry("/f.txt"), "no row is left at the old path")
        assertEquals(rig.drive.items["/g.txt"]?.id, rig.db.getEntry("/g.txt")?.remoteId, "the row at the new path is the uploaded item")
    }
}
