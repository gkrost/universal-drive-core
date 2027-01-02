package org.krost.unidrive.hydration

import kotlinx.coroutines.async
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.*
import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.engine.RemoteEnumeration
import org.krost.unidrive.engine.RemoteGather
import org.krost.unidrive.engine.RemoteOperationGuard
import org.krost.unidrive.sync.EnumerationTracker
import org.krost.unidrive.sync.FakeCloudProvider
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.*
import org.krost.unidrive.testing.TestScratch

/**
 * The mount operations (`ensureHydrated`, `uploadFromCache`, `deleteRemote`) on the mount front-end
 * of the mount's host, the production wiring (`MountEngine.over`).
 */
@Suppress("LargeClass")
class MountEngineOperationsTest {
    private lateinit var syncRoot: Path
    private lateinit var db: StateDatabase
    private lateinit var engine: MountHost
    private lateinit var provider: FakeCloudProvider
    private lateinit var dbFile: Path

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-engine-test")
        dbFile = TestScratch.directory("unidrive-engine-db").resolve("state.db")
        db = StateDatabase(dbFile)
        db.initialize()
        provider = FakeCloudProvider()
        engine =
            testHost(
                provider = provider,
                db = db,
                syncRoot = syncRoot,
            )
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    private fun trackedRow(
        path: String,
        isFolder: Boolean,
    ): org.krost.unidrive.sync.model.SyncEntry {
        val now = Instant.parse("2026-01-01T00:00:00Z")
        return org.krost.unidrive.sync.model.SyncEntry(
            path = path,
            remoteId = "id-$path",
            remoteHash = if (isFolder) null else "h",
            remoteSize = if (isFolder) 0 else 10,
            remoteModified = now,
            localMtime = now.toEpochMilli(),
            localSize = if (isFolder) 0 else 10,
            isFolder = isFolder,
            isPinned = false,
            isHydrated = true,
            lastSynced = now,
        )
    }

    private fun cloudItem(
        path: String,
        size: Long = 100,
        isFolder: Boolean = false,
        deleted: Boolean = false,
    ) = CloudItem(
        id = "id-$path",
        name = path.substringAfterLast("/"),
        path = path,
        size = size,
        isFolder = isFolder,
        modified = Instant.parse("2026-03-28T12:00:00Z"),
        created = Instant.parse("2026-03-28T10:00:00Z"),
        hash = "hash-$path",
        mimeType = "application/octet-stream",
        deleted = deleted,
    )

    @Test
    fun `folder delete refuses a child added since the last poll`() = runTest {
        db.upsertEntry(trackedRow("/dir", isFolder = true))
        provider.childrenByParent["/dir"] = listOf(cloudItem("/dir/new.txt"))

        for (permanent in listOf(false, true)) {
            assertFailsWith<FolderNotEmptyException> { MountEngine.over(engine).deleteRemote("/dir", permanent) }
        }
        assertTrue(provider.deletedPaths.isEmpty())
        assertNotNull(db.getEntry("/dir"), "refusal must not tombstone the folder")
    }

    // gkrost/unidrive-cli#634 B, #831: concurrent mount deletes by id share batched provider calls, each caller keeps its answer.
    @Test
    fun `concurrent file deletes share batched calls and each row follows its own answer`() = kotlinx.coroutines.runBlocking {
        val batches = java.util.concurrent.CopyOnWriteArrayList<List<String>>()
        val gate = kotlinx.coroutines.CompletableDeferred<Unit>()
        val batching =
            object : CloudProvider by provider {
                override fun capabilities() = provider.capabilities() + org.krost.unidrive.Capability.BatchDelete

                override suspend fun deleteMany(items: List<DeleteRequest>): List<Throwable?> {
                    batches += items.map { it.remoteId }
                    gate.await()
                    return items.map { if (it.remotePath == "/f3.txt") ProviderException("server refused /f3.txt") else null }
                }
            }
        val mount = MountEngine.over(testHost(provider = batching, db = db, syncRoot = syncRoot))
        val paths = (1..12).map { "/f$it.txt" }
        paths.forEach { db.upsertEntry(trackedRow(it, isFolder = false)) }

        val results =
            kotlinx.coroutines.coroutineScope {
                val calls = paths.map { p -> async { runCatching { mount.deleteRemote(p) } } }
                // Real time: the first calls hold the gate while the others reach the window.
                kotlinx.coroutines.delay(500)
                gate.complete(Unit)
                calls.map { it.await() }
            }

        assertEquals(paths.map { "id-$it" }.toSet(), batches.flatten().toSet())
        assertEquals(12, batches.sumOf { it.size }, "every row's id sent once")
        assertTrue(batches.size < 12, "batched: ${batches.map { it.size }}")
        assertTrue(results[2].exceptionOrNull() is ProviderException, "the refused item's caller gets its error")
        assertNotNull(db.getEntry("/f3.txt"), "a refused delete leaves its row alive")
        for (p in paths - "/f3.txt") assertNull(db.getEntry(p), "$p tombstoned after its delete")
    }

    @Test
    fun `folder delete probes known subfolders for unseen descendants`() = runTest {
        db.upsertEntry(trackedRow("/dir", isFolder = true))
        db.upsertEntry(trackedRow("/dir/sub", isFolder = true))
        provider.childrenByParent["/dir"] = listOf(cloudItem("/dir/sub", isFolder = true))
        provider.childrenByParent["/dir/sub"] = listOf(cloudItem("/dir/sub/new.txt"))

        assertFailsWith<FolderNotEmptyException> { engine.deleteRemote("/dir") }
        assertEquals(listOf("/dir", "/dir/sub"), provider.listChildrenCalls)
        assertTrue(provider.deletedPaths.isEmpty())
        assertNotNull(db.getEntry("/dir/sub"))
    }

    @Test
    fun `folder delete refuses a changed remote file`() = runTest {
        db.upsertEntry(trackedRow("/dir", isFolder = true))
        db.upsertEntry(trackedRow("/dir/a.txt", isFolder = false))
        provider.childrenByParent["/dir"] = listOf(cloudItem("/dir/a.txt"))

        assertFailsWith<FolderNotEmptyException> { engine.deleteRemote("/dir") }
        assertTrue(provider.deletedPaths.isEmpty())
        assertNotNull(db.getEntry("/dir/a.txt"))
    }

    @Test
    fun `folder delete leaves rows intact when the live listing fails`() = runTest {
        db.upsertEntry(trackedRow("/dir", isFolder = true))
        provider.listChildrenThrow["/dir"] = java.io.IOException("offline")

        assertFailsWith<java.io.IOException> { engine.deleteRemote("/dir") }
        assertTrue(provider.deletedPaths.isEmpty())
        assertNotNull(db.getEntry("/dir"))
    }

    @Test
    fun `folder delete still removes the unchanged observed subtree`() = runTest {
        db.upsertEntry(trackedRow("/dir", isFolder = true))
        val row = trackedRow("/dir/a.txt", isFolder = false)
        db.upsertEntry(row)
        provider.childrenByParent["/dir"] = listOf(
            cloudItem(row.path).copy(size = row.remoteSize, modified = row.remoteModified, hash = row.remoteHash),
        )

        engine.deleteRemote("/dir")
        assertEquals(listOf("/dir"), provider.deletedPaths)
        assertNull(db.getEntry(row.path))
    }

    // ── gkrost/unidrive-cli#635: the listing still shows the children this mount deleted a moment ago ───────────
    // `rm -rf` deletes the files first, then the folder. A listing that lags the trash (Internxt's does by minutes) still
    // returns the deleted children, and the snapshot guard, which compares against the alive rows only, took them for
    // children it had never seen: the strict rmdir of a folder emptied a second before answered not_empty.

    private fun unchangedCloudItem(row: SyncEntry): CloudItem =
        cloudItem(row.path, size = row.remoteSize, isFolder = row.isFolder).copy(
            id = row.remoteId!!,
            modified = row.remoteModified,
            hash = row.remoteHash,
        )

    @Test
    fun `#635 a folder emptied through the mount is deleted while the listing still shows the deleted file`() = runTest {
        val dir = trackedRow("/dir", isFolder = true)
        val file = trackedRow("/dir/a.txt", isFolder = false)
        db.upsertEntry(dir)
        db.upsertEntry(file)
        provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file)) // the listing lags the trash below

        engine.deleteRemote("/dir/a.txt")
        engine.deleteRemote("/dir")

        assertEquals(listOf("/dir/a.txt", "/dir"), provider.deletedPaths)
        assertNull(db.getEntry("/dir"))
    }

    @Test
    fun `#635 a deleted subfolder the listing still shows is not taken for an unseen child, nor is what it held`() = runTest {
        val dir = trackedRow("/dir", isFolder = true)
        val sub = trackedRow("/dir/sub", isFolder = true)
        val file = trackedRow("/dir/sub/b.txt", isFolder = false)
        for (row in listOf(dir, sub, file)) db.upsertEntry(row)
        provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(sub))
        provider.childrenByParent["/dir/sub"] = listOf(unchangedCloudItem(file))

        engine.deleteRemote("/dir/sub/b.txt")
        engine.deleteRemote("/dir/sub")
        engine.deleteRemote("/dir")

        assertEquals(listOf("/dir/sub/b.txt", "/dir/sub", "/dir"), provider.deletedPaths)
        assertEquals(
            listOf("/dir/sub", "/dir"),
            provider.listChildrenCalls,
            "a subfolder this mount deleted is not descended into",
        )
    }

    @Test
    fun `#635 a new item at a deleted file's name still refuses the folder delete`() = runTest {
        val dir = trackedRow("/dir", isFolder = true)
        val file = trackedRow("/dir/a.txt", isFolder = false)
        db.upsertEntry(dir)
        db.upsertEntry(file)
        engine.deleteRemote("/dir/a.txt")
        // Another device put a file of the same name there since: another cloud id, the mount has never seen it.
        provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file).copy(id = "id-other"))

        assertFailsWith<FolderNotEmptyException> { engine.deleteRemote("/dir") }
        assertEquals(listOf("/dir/a.txt"), provider.deletedPaths)
        assertNotNull(db.getEntry("/dir"))
    }

    @Test
    fun `#635 a deleted file that is alive again under another path still refuses the folder delete`() = runTest {
        val dir = trackedRow("/dir", isFolder = true)
        val file = trackedRow("/dir/a.txt", isFolder = false)
        db.upsertEntry(dir)
        db.upsertEntry(file)
        engine.deleteRemote("/dir/a.txt")
        // Restored and seen by a poll: an alive row holds the id again, so the listing's item is not a lagging one.
        db.upsertEntry(file.copy(path = "/elsewhere/a.txt"))
        provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file))

        assertFailsWith<FolderNotEmptyException> { engine.deleteRemote("/dir") }
        assertNotNull(db.getEntry("/dir"))
    }

    // gkrost/unidrive-cli#853: the cloud's own delta deleted the child, so the rows hold its id as DELETED while the
    // provider's listing can still name it for days — hydration.list answers from the alive view, and the client can
    // neither see the ghost nor unlink it. The tombstone passes over whatever receipt it carries: a reap's none, an
    // own delete's one older than the lagging window. An own delete within the window passes over first (#635).
    @Test
    fun `#853 a tombstone the rows hold, mount receipt or not, passes over a listed ghost`() = runTest {
        for (case in listOf("a reap's tombstone, no mount delete receipt", "an own delete outside the lagging window")) {
            setUp()
            val dir = trackedRow("/dir", isFolder = true)
            val file = trackedRow("/dir/a.txt", isFolder = false)
            db.upsertEntry(dir)
            db.upsertEntry(file)
            val throughTheMount = case.startsWith("an own")
            if (throughTheMount) {
                engine.deleteRemote(file.path)
                val old = Instant.now().minus(laggingWindow).minusSeconds(60).toString()
                rawUpdate("UPDATE sync_entries SET mount_deleted_at = '$old' WHERE path = '${file.path}'")
            } else {
                db.markDeleted(file.path) // a reconciler delete or an enumeration reap: no mount delete receipt
            }
            provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file))
            // a tombstone that is not an own recent delete is confirmed by a by-id probe: the cloud has no such item
            if (!throughTheMount || case.contains("outside")) {
                provider.getMetadataError = org.krost.unidrive.ProviderException("Item not found: ${file.path}")
            }

            engine.deleteRemote("/dir")
            assertEquals(if (throughTheMount) listOf("/dir/a.txt", "/dir") else listOf("/dir"), provider.deletedPaths, case)
            assertNull(db.getEntry("/dir"), case)
            tearDown()
        }
        setUp() // the @AfterTest closes this one
    }

    // A DELETED tombstone alone no longer outweighs a fresh listing that names the item: the by-id probe confirms it
    // once per ghost. A live answer (a reap's corroboration went wrong, a delta raced a re-upload under the same id) and
    // a probe that fails for any reason other than absence refuse; not-found, deleted and trashed answers pass over.
    @Test
    fun `#853 the by-id probe decides a ghost held DELETED, and only an absent, deleted or trashed answer passes it over`() = runTest {
        val cases =
            listOf(
                "live" to false,
                "outage" to false,
                "not found" to true,
                "deleted" to true,
                "trashed" to true,
            )
        for ((answer, passesOver) in cases) {
            setUp()
            val dir = trackedRow("/dir", isFolder = true)
            val file = trackedRow("/dir/a.txt", isFolder = false)
            db.upsertEntry(dir)
            db.upsertEntry(file)
            db.markDeleted(file.path) // a reap's tombstone: no mount delete receipt
            val listed = unchangedCloudItem(file)
            provider.childrenByParent["/dir"] = listOf(listed)
            when (answer) {
                "live" -> provider.metadataOverride[listed.path] = listed
                "outage" -> provider.getMetadataError = org.krost.unidrive.ProviderException("Service unavailable", httpStatus = 503)
                "not found" -> provider.getMetadataError = org.krost.unidrive.ProviderException("Item not found: ${listed.path}")
                "deleted" -> provider.metadataOverride[listed.path] = listed.copy(deleted = true)
                "trashed" -> provider.metadataOverride[listed.path] = listed.copy(trashed = true)
            }

            if (passesOver) {
                engine.deleteRemote("/dir")
                assertEquals(listOf("/dir"), provider.deletedPaths, answer)
                assertNull(db.getEntry("/dir"), answer)
            } else {
                assertFailsWith<FolderNotEmptyException>(answer) { engine.deleteRemote("/dir") }
                assertTrue(provider.deletedPaths.isEmpty(), answer)
                assertNotNull(db.getEntry("/dir"), answer)
            }
            tearDown()
        }
        setUp() // the @AfterTest closes this one
    }

    // The tombstone of another kind and the restore still refuse: a TRASHED row may be an un-trash the delta has not
    // re-delivered, and an alive row holding the listed id again is an item the client's comparison cannot have seen.
    @Test
    fun `#853 a TRASHED tombstone and an alive row holding the ghost's id still refuse the folder delete`() = runTest {
        for (case in listOf("a TRASHED tombstone", "an alive row holds the id again")) {
            setUp()
            val dir = trackedRow("/dir", isFolder = true)
            val file = trackedRow("/dir/a.txt", isFolder = false)
            db.upsertEntry(dir)
            db.upsertEntry(file)
            db.markDeleted(file.path)
            if (case == "a TRASHED tombstone") {
                rawUpdate("UPDATE sync_entries SET status = 'TRASHED' WHERE path = '${file.path}'")
            } else {
                db.upsertEntry(trackedRow("/elsewhere/b.txt", isFolder = false).copy(remoteId = file.remoteId))
            }
            provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file))

            assertFailsWith<FolderNotEmptyException>(case) { engine.deleteRemote("/dir") }
            assertNotNull(db.getEntry("/dir"), case)
            assertTrue(provider.deletedPaths.isEmpty(), case)
            tearDown()
        }
        setUp() // the @AfterTest closes this one
    }

    // gkrost/unidrive-cli#1220: once a provider-trash restore has resurrected its row (a post-window pass's merge), the
    // folder delete's snapshot guard no longer passes the id over: an alive row holds it, so the listed child is
    // COMPARED. One that differs refuses the delete like any changed child — before the resurrection the same listing
    // would pass the ghost over (the probe or the fresh receipt), never compare it.
    @Test
    fun `#1220 rmdir after a resurrection compares the restored child instead of passing over it`() = runTest {
        val dir = trackedRow("/dir", isFolder = true)
        val file = trackedRow("/dir/a.txt", isFolder = false)
        db.upsertEntry(dir)
        db.upsertEntry(file)
        engine.deleteRemote(file.path) // the mount's own delete: a fresh receipt holds the listing's item back
        val deletesBeforeRmdir = provider.deletedPaths.size
        rawUpdate("UPDATE sync_entries SET mount_deleted_at = '${Instant.now().minus(laggingWindow).minusSeconds(60)}' WHERE path = '${file.path}'")

        // A from-scratch pass re-lists the item; the receipt has left the window, so the merge resurrects the row.
        provider.deltaItems =
            listOf(
                CloudItem(
                    id = dir.remoteId!!, name = "dir", path = "/dir", size = 0, isFolder = true,
                    modified = null, created = null, hash = null, mimeType = null,
                ),
                CloudItem(
                    id = file.remoteId!!, name = "a.txt", path = "/dir/a.txt", size = 5, isFolder = false,
                    modified = null, created = null, hash = "h1", mimeType = null,
                ),
            )
        RemoteEnumeration(
            gather =
                RemoteGather(
                    provider = provider,
                    db = db,
                    guard =
                        RemoteOperationGuard(
                            standingScope = emptyList(),
                            syncPaths = emptyList(),
                            excludePatterns = emptyList(),
                            maxConcurrentTransfers = 2,
                            matchesGlob = { _, _ -> false },
                        ),
                    options = RemoteGather.Options(providerId = "test"),
                    listener = object : RemoteGather.Listener {},
                    log = org.slf4j.LoggerFactory.getLogger(MountEngineOperationsTest::class.java),
                ),
            db = db,
            tracker = EnumerationTracker(),
            reapGuards =
                RemoteEnumeration.ReapGuards(
                    cachePathOf = { dbFile.resolveSibling("cache").resolve(it.removePrefix("/")) },
                ),
            log = org.slf4j.LoggerFactory.getLogger(MountEngineOperationsTest::class.java),
        ).enumerate(reset = true)

        val resurrected = assertNotNull(db.getEntry("/dir/a.txt"), "the post-window pass resurrected the row")
        assertEquals(file.remoteId, resurrected.remoteId)

        // The provider's trash restore put different bytes under the same id than the row came back with.
        provider.childrenByParent["/dir"] = listOf(unchangedCloudItem(file).copy(size = 7, hash = "h2"))

        val refusal = assertFailsWith<UnobservedChildException> { engine.deleteRemote("/dir") }
        assertEquals(UnobservedChildException.CHANGED, refusal.reason)
        assertEquals("/dir/a.txt", refusal.childPath)
        assertEquals(deletesBeforeRmdir, provider.deletedPaths.size, "the delete refused, so nothing more was trashed")
        assertNotNull(db.getEntry("/dir"), "the refusal leaves the folder alone")
    }

    private val laggingWindow = org.krost.unidrive.engine.RemoteGather.LAGGING_LISTING_WINDOW

    // A second connection, as an older tombstone has no writer of its own in StateDatabase.
    private fun rawUpdate(sql: String) {
        java.sql.DriverManager.getConnection("jdbc:sqlite:$dbFile").use { c -> c.createStatement().use { it.executeUpdate(sql) } }
    }

    // ── archive#87 (WB-3): a folder delete forgets its subtree ─────────────────────────────────────────
    // The live case: a ~133k-item folder deleted in the mount left every row below it EXISTS in
    // state.db (only the folder's own row was tombstoned), so the next fresh mount listed the folder
    // again and planned the whole subtree for re-download.

    @Test
    fun `#87 deleting a folder forgets its subtree in one statement`() =
        runTest {
            db.upsertEntry(trackedRow("/big", isFolder = true))
            db.batch {
                for (i in 1..20_000) db.upsertEntry(trackedRow("/big/f$i.txt", isFolder = false))
            }

            engine.deleteRemote("/big")

            assertTrue(provider.deletedPaths.contains("/big"), "the folder is trashed remotely, once")
            assertEquals(
                org.krost.unidrive.sync.model.EntryStatus.DELETED,
                db.statusOf("/big"),
                "the folder's own row is tombstoned",
            )
            assertEquals(
                org.krost.unidrive.sync.model.EntryStatus.DELETED,
                db.statusOf("/big/f1.txt"),
                "the subtree is tombstoned by the delete itself",
            )
            assertEquals(
                org.krost.unidrive.sync.model.EntryStatus.DELETED,
                db.statusOf("/big/f20000.txt"),
                "the LAST row of the subtree is tombstoned too — nothing below the folder stayed EXISTS",
            )
            // The hydration-cache tree's eviction lives in HydrationImpl.rmdir (evictCacheTree) and is
            // pinned by the verb-level test there; deleteRemote itself only owns state.db.
        }

    @Test
    fun `#87 a folder whose name has a character outside the BMP forgets its subtree too`() =
        runTest {
            // A surrogate pair is two UTF-16 units but one SQLite character: a length-based
            // substr match tombstoned nothing below such a folder. The sibling whose name only
            // shares the prefix without the slash must stay alive.
            val folder = "/photos \uD83D\uDCF7"
            db.upsertEntry(trackedRow(folder, isFolder = true))
            db.upsertEntry(trackedRow("$folder/a.jpg", isFolder = false))
            db.upsertEntry(trackedRow("$folder/sub/b.jpg", isFolder = false))
            db.upsertEntry(trackedRow("${folder}0.txt", isFolder = false))
            db.upsertEntry(trackedRow("$folder.txt", isFolder = false))

            engine.deleteRemote(folder)

            assertEquals(org.krost.unidrive.sync.model.EntryStatus.DELETED, db.statusOf("$folder/a.jpg"))
            assertEquals(org.krost.unidrive.sync.model.EntryStatus.DELETED, db.statusOf("$folder/sub/b.jpg"))
            assertEquals(org.krost.unidrive.sync.model.EntryStatus.EXISTS, db.statusOf("${folder}0.txt"))
            assertEquals(org.krost.unidrive.sync.model.EntryStatus.EXISTS, db.statusOf("$folder.txt"))
        }
    @Test
    fun `#87 a delta that reports the trashed subtree leaves the tombstones alone`() =
        runTest {
            db.upsertEntry(trackedRow("/big", isFolder = true))
            db.upsertEntry(trackedRow("/big/f1.txt", isFolder = false))
            engine.deleteRemote("/big")

            // The trash has landed remotely: the next delta reports the items deleted. The delta path
            // skips deleted items and the tombstones stay exactly as the delete left them — neither
            // side undoes the other.
            provider.deltaItems = listOf(
                cloudItem("/big", deleted = true),
                cloudItem("/big/f1.txt", deleted = true),
            )
            provider.deltaCursor = "after-trash"
            engine.enumerateRemoteIntoState(reset = false)

            assertEquals(
                org.krost.unidrive.sync.model.EntryStatus.DELETED,
                db.statusOf("/big"),
            )
            assertEquals(
                org.krost.unidrive.sync.model.EntryStatus.DELETED,
                db.statusOf("/big/f1.txt"),
            )
        }

    // ── Hydration SPI: ensureHydrated / uploadFromCache ───────────────────────

    @Test
    fun `ensureHydrated downloads a missing file and returns the local cache path`() =
        runTest {
            // Use a dedicated temp cache root so the test does not pollute ~/.cache.
            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val engineWithCache =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )

            // Seed remote content and an unhydrated DB entry.
            provider.files["/foo.txt"] = "hello".toByteArray()
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/foo.txt",
                    remoteId = "id-/foo.txt",
                    remoteHash = "hash-/foo.txt",
                    remoteSize = 5L,
                    remoteModified = java.time.Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            val cachePath = engineWithCache.ensureHydrated("/foo.txt")

            assertTrue(Files.exists(cachePath), "cache file must exist after ensureHydrated")
            assertEquals(5L, Files.size(cachePath), "cache file must contain the remote content")
            assertEquals(true, db.getEntry("/foo.txt")?.isHydrated, "DB row must be marked hydrated")
        }

    @Test
    fun `ensureHydrated is idempotent — warm path skips re-download`() =
        runTest {
            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val engineWithCache =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )

            provider.files["/bar.txt"] = "world".toByteArray()
            // Pre-create the cache file and mark as hydrated — warm path.
            val expectedCachePath = cacheRoot.resolve("unidrive/hydration/default/bar.txt")
            Files.createDirectories(expectedCachePath.parent)
            Files.writeString(expectedCachePath, "world")
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/bar.txt",
                    remoteId = "id-/bar.txt",
                    remoteHash = "hash-/bar.txt",
                    remoteSize = 5L,
                    remoteModified = java.time.Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.now(),
                ),
            )
            val callsBefore = provider.downloadByIdCalls.size + provider.downloadByPathCalls.size

            val cachePath = engineWithCache.ensureHydrated("/bar.txt")

            assertEquals(expectedCachePath, cachePath)
            val callsAfter = provider.downloadByIdCalls.size + provider.downloadByPathCalls.size
            assertEquals(
                callsBefore,
                callsAfter,
                "warm path must not call the provider download at all",
            )
        }

    @Test
    fun `uploadFromCache uploads the cache file and updates state`() =
        runTest {
            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val engineWithCache =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )

            // Create a local cache file.
            val cacheFile = cacheRoot.resolve("foo.txt")
            Files.writeString(cacheFile, "hello")
            // Seed the DB entry (hydrated, has a remoteId).
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/foo.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            engineWithCache.uploadFromCache("/foo.txt", cacheFile)

            assertTrue(
                provider.uploadedPaths.contains("/foo.txt"),
                "provider must have received the upload; got: ${provider.uploadedPaths}",
            )
            assertEquals(
                "hello",
                String(provider.files["/foo.txt"] ?: ByteArray(0)),
                "remote content must match the cache file",
            )
            val entry = db.getEntry("/foo.txt")
            assertNotNull(entry, "DB entry must exist after uploadFromCache")
            assertTrue(entry.isHydrated, "DB row must remain hydrated after upload")
        }

    @Test
    fun `uploadFromCache emits audit log on success`() =
        runTest {
            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val auditLog = RecordingAudit()
            val engineWithAudit =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                    auditLog = auditLog,
                )

            val cacheFile = cacheRoot.resolve("foo.txt")
            Files.writeString(cacheFile, "hello")
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/foo.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            engineWithAudit.uploadFromCache("/foo.txt", cacheFile)

            assertEquals(listOf("Upload /foo.txt success"), auditLog.lines)
        }

    @Test
    fun `uploadFromCache emits audit log when provider throws`() =
        runTest {
            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val auditLog = RecordingAudit()
            val engineWithAudit =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                    auditLog = auditLog,
                )

            provider.uploadFailCount = 1

            val cacheFile = cacheRoot.resolve("foo.txt")
            Files.writeString(cacheFile, "hello")
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/foo.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            assertFailsWith<Exception> {
                engineWithAudit.uploadFromCache("/foo.txt", cacheFile)
            }

            val line = auditLog.lines.single()
            assertTrue(line.startsWith("Upload /foo.txt failed:"), line)
        }

    // ── uploadFromCache: excluded-path guard (keep-local, surface (b) fix) ───

    @Test
    fun `uploadFromCache does not upload excluded desktop-junk paths`() =
        runTest {
            // Paths that match DEFAULT_EXCLUDE_PATTERNS: .directory.lock, Thumbs.db, *.tmp
            val excludedPaths = listOf(
                "/.directory.lock",
                "/sub/.directory.lock",
                "/Thumbs.db",
                "/pics/Thumbs.db",
                "/work/draft.tmp",
            )
            val cacheRoot = TestScratch.directory("unidrive-excl-test")
            val engineWithDefaults =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )

            for (excludedPath in excludedPaths) {
                val cacheFile = TestScratch.file("excl-cache", ".bin")
                Files.writeString(cacheFile, "junk")
                val uploadsBefore = provider.uploadedPaths.size

                engineWithDefaults.uploadFromCache(excludedPath, cacheFile)

                assertEquals(
                    uploadsBefore,
                    provider.uploadedPaths.size,
                    "provider.upload must NOT be called for excluded path $excludedPath",
                )
            }
        }

    @Test
    fun `uploadFromCache uploads non-excluded paths normally`() =
        runTest {
            val cacheRoot = TestScratch.directory("unidrive-excl-nonexcl-test")
            val engineWithDefaults =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )

            val cacheFile = TestScratch.file("real-cache", ".bin")
            Files.writeString(cacheFile, "real content")
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/real.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            engineWithDefaults.uploadFromCache("/real.txt", cacheFile)

            assertTrue(
                provider.uploadedPaths.contains("/real.txt"),
                "provider.upload MUST be called for a non-excluded path; got: ${provider.uploadedPaths}",
            )
        }

    @Test
    fun `uploadFromCache advances the local watermark for skipped excluded paths (no recovery replay)`() =
        runTest {
            // Skipping the upload must still advance localMtime: the co-daemon's
            // crash-recovery scanner replays open_write for any cache file whose mtime
            // exceeds HydrationImpl.lastSynced() (= localMtime); a skipped keep-local file
            // with a stale/absent watermark would be replayed on EVERY daemon restart.
            val cacheRoot = TestScratch.directory("unidrive-excl-watermark-test")
            val engineWithDefaults =
                testHost(
                    provider = provider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                )
            val excludedPath = "/sub/.directory.lock"
            val cacheFile = TestScratch.file("excl-watermark", ".bin")
            Files.writeString(cacheFile, "junk")
            val cacheMtime = Files.getLastModifiedTime(cacheFile).toMillis()

            engineWithDefaults.uploadFromCache(excludedPath, cacheFile)

            val entry = db.getEntry(excludedPath)
            assertNotNull(entry, "skip path must persist a keep-local row so recovery has a watermark")
            assertEquals(
                cacheMtime,
                entry.localMtime,
                "localMtime watermark must equal the cache file mtime so crash-recovery does not replay the excluded file",
            )
            assertNull(entry.remoteId, "excluded keep-local file must NOT get a remoteId (never uploaded)")
            assertFalse(
                provider.uploadedPaths.contains(excludedPath),
                "provider.upload must not be called for the excluded path",
            )
        }

    @Test
    fun `ensureHydrated rejects a corrupted download when verifyIntegrity is enabled`() =
        runTest {
            // Minimal CloudProvider that returns Sha256Hex as its hash algorithm so
            // the integrity check is active, and serves fixed "hello" bytes on download.
            val corruptContent = "hello".toByteArray()
            val hashingProvider =
                object : CloudProvider {
                    override val allowsDuplicateNames = false
                    override val id = "fake-hashing"
                    override val displayName = "Fake Hashing"
                    override var isAuthenticated = true

                    override fun capabilities(): Set<Capability> = setOf(Capability.Delta)

                    override fun hashAlgorithm(): HashAlgorithm? = HashAlgorithm.Sha256Hex

                    override suspend fun authenticate() {}

                    override suspend fun logout() {}

                    override suspend fun listChildren(path: String) = emptyList<CloudItem>()

                    override suspend fun getMetadata(path: String) =
                        CloudItem(
                            id = "id-$path",
                            name = path.substringAfterLast("/"),
                            path = path,
                            size = corruptContent.size.toLong(),
                            isFolder = false,
                            modified = Instant.now(),
                            created = Instant.now(),
                            hash = null,
                            mimeType = null,
                        )

                    override suspend fun download(
                        remotePath: String,
                        destination: Path,
                    ): Long {
                        Files.createDirectories(destination.parent)
                        Files.write(destination, corruptContent)
                        return corruptContent.size.toLong()
                    }

                    override suspend fun downloadById(
                        remoteId: String,
                        remotePath: String,
                        destination: Path,
                    ): Long = download(remotePath, destination)

                    override suspend fun upload(
                        localPath: Path,
                        remotePath: String,
                        existingRemoteId: String?,
                        ifMatchETag: String?,
                        onProgress: ((Long, Long) -> Unit)?,
                    ): CloudItem = getMetadata(remotePath)

                    override suspend fun delete(remotePath: String, ifMatchETag: String?) {}

                    override suspend fun createFolder(path: String): CloudItem = getMetadata(path)

                    override suspend fun move(
                        fromPath: String,
                        toPath: String,
                        ifMatchETag: String?,
                    ): CloudItem = getMetadata(toPath)

                    override suspend fun delta(
                        cursor: String?,
                        onPageProgress: ((Int) -> Unit)?,
                        scanContext: org.krost.unidrive.ScanContext?,
                    ) = DeltaPage(items = emptyList(), cursor = "c", hasMore = false)

                    override suspend fun quota() = QuotaInfo(total = 0, used = 0, remaining = 0)
                }

            val cacheRoot = TestScratch.directory("unidrive-cache-test")
            val engineWithIntegrity =
                testHost(
                    provider = hashingProvider,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = cacheRoot,
                    verifyIntegrity = true,
                )

            // Remote content is "hello" but the DB entry records a bogus expected hash
            // that will never match the actual SHA-256 of "hello".
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/corrupt.txt",
                    remoteId = "id-/corrupt.txt",
                    remoteHash = "000000000000000000000000000000000000000000000000000000000000dead",
                    remoteSize = 5L,
                    remoteModified = java.time.Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = java.time.Instant.now(),
                ),
            )

            val expectedCachePath = cacheRoot.resolve("unidrive/hydration/default/corrupt.txt")

            val refused =
                assertFailsWith<org.krost.unidrive.RemoteContentRefusedDownloadException>(
                    "ensureHydrated must throw when the downloaded file fails the integrity check",
                ) {
                    engineWithIntegrity.ensureHydrated("/corrupt.txt")
                }
            assertEquals(RemoteIncompleteMemory.HASH_MISMATCH_REASON, refused.reason)
            assertFalse(
                Files.exists(expectedCachePath),
                "corrupted cache file must be deleted after integrity failure",
            )
        }

    // ── deleteRemote idempotency ──────────────────────────────────────────────

    @Test
    fun `deleteRemote_treats_folder_not_found_resolution_error_as_already_deleted`() =
        runTest {
            // Guards: deleteRemote must NOT throw when the provider
            // throws ProviderException("Folder not found: <seg> in <path>") —
            // the typed path-resolution failure emitted by InternxtProvider.resolveFolder
            // when a parent folder is already gone on the remote.
            // markDeleted must still run — the postcondition is "path gone from cloud".
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/gone.txt",
                    remoteId = "rid-gone",
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = Instant.now(),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
            provider.deleteThrow = ProviderException("Folder not found: gone in /gone.txt")

            engine.deleteRemote("/gone.txt")   // must not throw

            assertNull(db.getEntry("/gone.txt"), "markDeleted must have run: row must not be alive")
            val tombstone = db.recovery.allEntriesAnyStatus().find { it.path == "/gone.txt" }
            assertNotNull(tombstone, "DELETED tombstone must exist for reconciler tracking")
        }

    @Test
    fun `deleteRemote_treats_item_not_found_metadata_miss_as_already_deleted`() =
        runTest {
            // Guards: deleteRemote must NOT throw when the provider
            // throws ProviderException("Item not found: <path>") —
            // the typed metadata-miss emitted by InternxtProvider.getMetadata
            // when the leaf item itself is absent (parent exists, leaf is gone).
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/gone-leaf.txt",
                    remoteId = "rid-gone-leaf",
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = Instant.now(),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
            provider.deleteThrow = ProviderException("Item not found: /gone-leaf.txt")

            engine.deleteRemote("/gone-leaf.txt")   // must not throw

            assertNull(db.getEntry("/gone-leaf.txt"), "markDeleted must have run: row must not be alive")
            val tombstone = db.recovery.allEntriesAnyStatus().find { it.path == "/gone-leaf.txt" }
            assertNotNull(tombstone, "DELETED tombstone must exist for reconciler tracking")
        }

    @Test
    fun `deleteRemote_does_not_swallow_5xx_mentioning_404_in_message`() =
        runTest {
            // Guards: codex P2 — free-text substring matching on "not found" / "404"
            // can misclassify a real 5xx/proxy error as "already gone", silently
            // tombstoning a live file. This test proves the hole is closed:
            // a ProviderException whose MESSAGE contains "404" or "not found" but
            // does NOT carry a recognised typed not-found prefix must re-throw.
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/live.txt",
                    remoteId = "rid-live",
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = Instant.now(),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
            // 502 proxy error whose body happens to contain both "404" and "not found" —
            // the old free-text check would have swallowed this and tombstoned a live file.
            provider.deleteThrow = ProviderException("502 Bad Gateway: upstream /live.txt not found (404)")

            assertFailsWith<ProviderException> { engine.deleteRemote("/live.txt") }
            assertNotNull(db.getEntry("/live.txt"), "row must remain alive — 5xx must not tombstone a live file")
        }

    @Test
    fun `deleteRemote_rethrows_non_provider_exception`() =
        runTest {
            // Guards: isAlreadyGone only accepts ProviderException subtypes;
            // a bare RuntimeException (e.g. from a mock or unexpected code path)
            // must re-throw unchanged.
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/network-err.txt",
                    remoteId = "rid-net",
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = Instant.now(),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
            provider.deleteThrow = RuntimeException("Connection reset by peer")

            assertFailsWith<RuntimeException> { engine.deleteRemote("/network-err.txt") }
            assertNotNull(db.getEntry("/network-err.txt"), "row must remain alive after non-provider error")
        }

    @Test
    fun `deleteRemote_rethrows_non_not_found_provider_errors`() =
        runTest {
            // Guards: real provider errors (5xx, auth, throttle) must NOT be swallowed.
            // The row must remain alive — EIO is the correct outcome.
            db.upsertEntry(
                org.krost.unidrive.sync.model.SyncEntry(
                    path = "/server-error.txt",
                    remoteId = "rid-err",
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = Instant.now(),
                    localMtime = null,
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
            provider.deleteThrow = ProviderException("500 Internal Server Error")

            assertFailsWith<ProviderException> { engine.deleteRemote("/server-error.txt") }
            assertNotNull(db.getEntry("/server-error.txt"), "row must remain alive after real error")
        }

    // ── archive#403: a twin of a duplicate remote name shares its remote path with the item at the name ─────────────

    @Test
    fun `#403 the mount deletes and renames a row with a cloud id by that id`() =
        runTest {
            val byId = mutableListOf<String>()
            val idAware =
                object : CloudProvider by provider {
                    override suspend fun deleteById(
                        remoteId: String,
                        remotePath: String,
                    ) {
                        byId += "delete $remoteId $remotePath"
                    }

                    override suspend fun moveById(
                        remoteId: String,
                        fromPath: String,
                        toPath: String,
                        ifMatchETag: String?,
                    ): CloudItem {
                        byId += "move $remoteId $fromPath $toPath"
                        return cloudItem(toPath).copy(id = remoteId)
                    }
                }
            val mountEngine = testHost(provider = idAware, db = db, syncRoot = syncRoot)
            db.upsertEntry(trackedRow("/dup.txt", isFolder = false))
            db.upsertEntry(trackedRow("/dup (dup-bbbbbbbb).txt", isFolder = false).copy(remoteId = "bbbbbbbb-2", remotePath = "/dup.txt"))
            db.upsertEntry(trackedRow("/other (dup-cccccccc).txt", isFolder = false).copy(remoteId = "cccccccc-3", remotePath = "/other.txt"))

            mountEngine.deleteRemote("/dup (dup-bbbbbbbb).txt")
            mountEngine.renameRemote("/other (dup-cccccccc).txt", "/renamed.txt")

            assertEquals(listOf("delete bbbbbbbb-2 /dup.txt", "move cccccccc-3 /other.txt /renamed.txt"), byId)
            assertTrue(provider.deletedPaths.isEmpty(), "never a delete by the shared path")
            assertTrue(provider.movedPaths.isEmpty(), "never a move by the shared path")
            assertEquals(org.krost.unidrive.sync.model.EntryStatus.EXISTS, db.statusOf("/dup.txt"), "the item at the name is untouched")
        }

    @Test
    fun `a tracked folder sends its kind to a provider that supports typed delete`() =
        runTest {
            val calls = mutableListOf<Triple<String, String, Boolean>>()
            val typed =
                object : CloudProvider by provider, org.krost.unidrive.TypedDeleteProvider {
                    override suspend fun deleteById(remoteId: String, remotePath: String, isFolder: Boolean) {
                        calls += Triple(remoteId, remotePath, isFolder)
                    }
                }
            val mountEngine = testHost(provider = typed, db = db, syncRoot = syncRoot)
            val row = trackedRow("/folder", isFolder = true)
            db.upsertEntry(row)
            mountEngine.deleteRemote("/folder")
            assertEquals(listOf(Triple(row.remoteId, "/folder", true)), calls)
        }

    // ── archive#511: the write token of a provider with versions of its own (OneDrive: the Graph eTag) ─────────────────────

    /**
     * OneDrive as the mount sees it: versions of its own, a guarded replace that answers with the next version, and a
     * 412 that lands the bytes as a kept-both copy beside the item (what OneDriveProvider.upload does).
     */
    private class VersionedProvider(
        private val inner: FakeCloudProvider,
    ) : CloudProvider by inner {
        override val id = "onedrive"
        override val reportsItemVersions = true
        val ifMatches = mutableListOf<String?>()
        var conflictOnNextUpload = false

        /** gkrost/unidrive-cli#452: a write landing on the cache copy while the provider's upload runs. */
        var writeDuringUpload = false
        var cloudVersion = "\"{A},2\""

        override suspend fun getMetadata(path: String): CloudItem =
            CloudItem(
                id = "id-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = 3,
                isFolder = false,
                modified = Instant.parse("2026-03-28T12:00:00Z"),
                created = null,
                hash = "web-hash",
                mimeType = null,
                version = cloudVersion,
            )

        override suspend fun upload(
            localPath: Path,
            remotePath: String,
            existingRemoteId: String?,
            ifMatchETag: String?,
            onProgress: ((Long, Long) -> Unit)?,
        ): CloudItem {
            ifMatches += ifMatchETag
            if (conflictOnNextUpload) {
                conflictOnNextUpload = false
                // The provider reads the bytes as they were sent; a concurrent write lands after they left.
                val size = Files.size(localPath)
                if (writeDuringUpload) Files.writeString(localPath, "written while uploading")
                val copy = remotePath.substringBeforeLast('.') + " 1." + remotePath.substringAfterLast('.')
                return CloudItem(
                    id = "copy-id",
                    name = copy.substringAfterLast('/'),
                    path = copy,
                    size = size,
                    isFolder = false,
                    modified = Instant.now(),
                    created = null,
                    hash = "copy-hash",
                    mimeType = null,
                    version = "\"{C},1\"",
                    keptBoth = true,
                )
            }
            return CloudItem(
                id = existingRemoteId ?: "new-id",
                name = remotePath.substringAfterLast('/'),
                path = remotePath,
                size = Files.size(localPath),
                isFolder = false,
                modified = Instant.now(),
                created = null,
                hash = "sent-hash",
                mimeType = null,
                version = "\"{A},9\"",
            )
        }
    }

    private fun versionedMount(): Pair<VersionedProvider, MountEngine> {
        val versioned = VersionedProvider(FakeCloudProvider())
        val host =
            testHost(
                provider = versioned,
                db = db,
                syncRoot = syncRoot,
                cacheRoot = TestScratch.directory("unidrive-cache-511"),
            )
        return versioned to host.mount
    }

    private fun versionedRow(path: String) =
        trackedRow(path, isFolder = false).copy(remoteHash = "qx-hash", remoteVersion = "\"{A},1\"", localMtime = null)

    @Test
    fun `#511 a mount write hands the row's version to OneDrive as If-Match and stores the version it answers with`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(versionedRow("/doc.txt"))
            val cache = mount.resolveCachePath("/doc.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "edit")

            mount.uploadMountWriteFromCache("/doc.txt", cache, baseToken = "\"{A},1\"")

            assertEquals(listOf<String?>("\"{A},1\""), versioned.ifMatches, "the stopgap's null If-Match for OneDrive is gone")
            val row = assertNotNull(db.getEntry("/doc.txt"))
            assertEquals("\"{A},9\"", row.remoteVersion, "the next edit is based on the version just written")
            assertEquals("sent-hash", row.remoteHash, "the content hash stays the change-detection hash")
        }

    @Test
    fun `#511 a content-hash base is never sent to OneDrive as If-Match`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(versionedRow("/doc.txt").copy(remoteVersion = null))
            val cache = mount.resolveCachePath("/doc.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "edit")

            mount.uploadMountWriteFromCache("/doc.txt", cache, baseToken = "qx-hash")

            assertEquals(listOf<String?>(null), versioned.ifMatches, "no version known: unconditional, the provider fetches the eTag")
        }

    @Test
    fun `#511 a 412 lands as one kept-both copy, the cloud version keeps the path, and nothing is sent again`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(versionedRow("/doc.txt"))
            db.markEdited("/doc.txt", "\"{A},1\"")
            val cache = mount.resolveCachePath("/doc.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "edit")
            versioned.conflictOnNextUpload = true

            val outcome = mount.uploadMountWriteFromCache("/doc.txt", cache, baseToken = "\"{A},1\"")

            assertEquals(1, versioned.ifMatches.size, "one upload, no retry and no second copy")
            assertEquals("/doc 1.txt", outcome.keptBothAs)
            val original = assertNotNull(db.getEntry("/doc.txt"))
            assertEquals("id-/doc.txt", original.remoteId, "the row stays the cloud item's, not the copy's")
            assertEquals("\"{A},2\"", original.remoteVersion, "it takes the cloud's current version")
            assertEquals("web-hash", original.remoteHash)
            assertFalse(original.isHydrated, "the cloud's version downloads on the next read")
            assertNull(original.editBase, "the edit is in the cloud (as the copy): nothing is owed any more")
            assertFalse(Files.exists(cache), "no cache copy of the edit stays under the original's path")
            val copy = assertNotNull(db.getEntry("/doc 1.txt"), "the copy has a row of its own")
            assertEquals("copy-id", copy.remoteId)
            assertEquals("\"{C},1\"", copy.remoteVersion)
            assertTrue(copy.isHydrated, "the copy's bytes are the cache copy that was sent")
            assertEquals("edit", Files.readString(mount.resolveCachePath("/doc 1.txt")))
            assertFalse(mount.servesFromLocalCopy(original), "a read of the original does not serve the edit")
        }

    @Test
    fun `#452 a kept-both copy that cannot be adopted still deletes the cache copy whose stats the upload saw`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(versionedRow("/doc.txt"))
            db.markEdited("/doc.txt", "\"{A},1\"")
            // A row already at the copy's name: the kept copy cannot be adopted there.
            db.upsertEntry(trackedRow("/doc 1.txt", isFolder = false))
            val cache = mount.resolveCachePath("/doc.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "edit")
            versioned.conflictOnNextUpload = true

            val outcome = mount.uploadMountWriteFromCache("/doc.txt", cache, baseToken = "\"{A},1\"")

            assertEquals("/doc 1.txt", outcome.keptBothAs)
            assertFalse(outcome.copyAdopted, "the taken name refused the adoption")
            assertEquals("h", assertNotNull(db.getEntry("/doc 1.txt")).remoteHash, "the name's own row was not adopted over")
            assertFalse(Files.exists(cache), "the cache copy held exactly the bytes that were sent: nothing of the row's is lost")
            val original = assertNotNull(db.getEntry("/doc.txt"))
            assertNull(original.editBase, "nothing was written during the upload: the row keeps no edit")
            assertFalse(original.isHydrated)
        }

    @Test
    fun `#452 a kept-both upload keeps a cache copy written during the upload and marks the row edited`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(versionedRow("/doc.txt"))
            db.markEdited("/doc.txt", "\"{A},1\"")
            db.upsertEntry(trackedRow("/doc 1.txt", isFolder = false))
            val cache = mount.resolveCachePath("/doc.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "edit")
            versioned.conflictOnNextUpload = true
            versioned.writeDuringUpload = true

            val outcome = mount.uploadMountWriteFromCache("/doc.txt", cache, baseToken = "\"{A},1\"")

            assertEquals("/doc 1.txt", outcome.keptBothAs)
            assertFalse(outcome.copyAdopted)
            assertTrue(Files.exists(cache), "the bytes written during the upload are nowhere else: the copy stays")
            assertEquals("written while uploading", Files.readString(cache))
            assertEquals("h", assertNotNull(db.getEntry("/doc 1.txt")).remoteHash, "the name's own row was not adopted over")
            val original = assertNotNull(db.getEntry("/doc.txt"))
            assertEquals("\"{A},2\"", original.editBase, "the kept bytes are an edit based on the version the row now records")
            assertFalse(original.isHydrated, "the row's cloud version still downloads beside the kept copy")
            assertTrue(mount.servesFromLocalCopy(original), "a read of the original serves the kept bytes, not a download")
        }

    @Test
    fun `#1870 a kept-both create collision leaves the cloud item at the path and adopts the copy`() =
        runTest {
            val (versioned, mount) = versionedMount()
            val pending =
                SyncEntry(
                    path = "/new.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = 1000L,
                    localSize = 4L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                    cacheBacked = true,
                )
            db.upsertEntry(pending)
            val cache = mount.resolveCachePath("/new.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "mine")
            versioned.conflictOnNextUpload = true

            val outcome = mount.uploadFromCache("/new.txt", cache)

            assertEquals("/new 1.txt", outcome.keptBothAs)
            assertTrue(outcome.copyAdopted)
            val original = assertNotNull(db.getEntry("/new.txt"))
            assertEquals("id-/new.txt", original.remoteId, "the path takes the other device's item, not the copy's")
            assertEquals("\"{A},2\"", original.remoteVersion)
            assertEquals("web-hash", original.remoteHash)
            assertFalse(original.isHydrated, "the other device's item downloads on the next read")
            assertFalse(Files.exists(cache), "the cache copy moved to the conflict copy")
            val copy = assertNotNull(db.getEntry("/new 1.txt"), "the conflict copy gets its own row")
            assertEquals("copy-id", copy.remoteId)
            assertTrue(copy.isHydrated)
            assertEquals("mine", Files.readString(mount.resolveCachePath("/new 1.txt")))
        }

    @Test
    fun `#1870 a kept-both create collision whose cloud lookup fails drops the pending row`() =
        runTest {
            val versioned = VersionedProvider(FakeCloudProvider())
            val failing =
                object : CloudProvider by versioned {
                    override suspend fun getMetadata(path: String): CloudItem = throw java.io.IOException("transient lookup failure")
                }
            val host =
                testHost(
                    provider = failing,
                    db = db,
                    syncRoot = syncRoot,
                    cacheRoot = TestScratch.directory("unidrive-cache-1870"),
                )
            val mount = host.mount
            db.upsertEntry(
                SyncEntry(
                    path = "/new.txt",
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = 1000L,
                    localSize = 4L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                    cacheBacked = true,
                ),
            )
            val cache = mount.resolveCachePath("/new.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "mine")
            versioned.conflictOnNextUpload = true

            val outcome = mount.uploadFromCache("/new.txt", cache)

            assertEquals("/new 1.txt", outcome.keptBothAs)
            assertTrue(outcome.copyAdopted)
            assertNull(db.getEntry("/new.txt"), "no stale pending row blocks the path for the next re-read")
            assertEquals("copy-id", assertNotNull(db.getEntry("/new 1.txt")).remoteId)
        }

    private fun neverUploadedRow(path: String) =
        trackedRow(path, isFolder = false).copy(remoteId = null, remoteHash = null, remoteSize = 0, remoteModified = null, localSize = 4, cacheBacked = true)

    @Test
    fun `#1870 a create that met an item renamed onto its name in the cloud leaves the renamed item's row alone`() =
        runTest {
            val (versioned, mount) = versionedMount()
            val renamed = trackedRow("/old.txt", isFolder = false).copy(remoteId = "id-/new.txt", isPinned = true, cacheBacked = true)
            db.upsertEntry(renamed)
            db.upsertEntry(neverUploadedRow("/new.txt"))
            val cache = mount.resolveCachePath("/new.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "mine")
            versioned.conflictOnNextUpload = true

            mount.uploadFromCache("/new.txt", cache)

            assertEquals(renamed, db.getEntry("/old.txt"), "the next poll moves this row; its cache copy is found by its path")
            assertNull(db.getEntry("/new.txt"))
            assertEquals("copy-id", assertNotNull(db.getEntry("/new 1.txt")).remoteId)
        }

    @Test
    fun `#1870 bytes written while a create collided stay a new file and never an edit of the other device's item`() =
        runTest {
            val (versioned, mount) = versionedMount()
            db.upsertEntry(trackedRow("/new 1.txt", isFolder = false))
            db.upsertEntry(neverUploadedRow("/new.txt"))
            val cache = mount.resolveCachePath("/new.txt").also { Files.createDirectories(it.parent) }
            Files.writeString(cache, "mine")
            versioned.conflictOnNextUpload = true
            versioned.writeDuringUpload = true

            assertFalse(mount.uploadFromCache("/new.txt", cache).copyAdopted)

            val row = assertNotNull(db.getEntry("/new.txt"))
            assertTrue(row.isPendingUpload, "still owed: $row")
            assertEquals("written while uploading", Files.readString(cache))
        }
}
