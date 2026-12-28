package org.krost.unidrive.hydration

import org.krost.unidrive.engine.MountHost
import org.krost.unidrive.sync.DEFAULT_TOMBSTONE_RETENTION_DAYS
import org.krost.unidrive.sync.purgeExpiredTombstones
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.test.runTest
import org.krost.unidrive.CloudItem
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.ProviderException
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.SyncEngine
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

class HydrationImplNamespaceTest {

    private class NamespaceFakeProvider : CloudProvider {
        override val allowsDuplicateNames = false
        override val id = "fake-ns"
        override val displayName = "Fake (namespace test)"
        override var isAuthenticated = true

        var lastCreatedFolder: String? = null
        val createdFolders = java.util.Collections.synchronizedList(mutableListOf<String>())
        var lastDeletedPath: String? = null
        var throwOnCreate: Throwable? = null

        // gkrost/unidrive-cli#1211: how many createFolder attempts [throwOnCreate] fails before the fake answers again;
        // 1 = the one-shot refusal every test but the persistent-503 classification one uses.
        var throwOnCreateAttempts = 1
        var throwOnDelete: Throwable? = null
        var children: List<CloudItem> = emptyList()

        // gkrost/unidrive-cli#853: listings by path (the snapshot guard descends); a path not named here answers [children].
        var childrenByPath: Map<String, List<CloudItem>> = emptyMap()

        // gkrost/unidrive-cli#452: the item the metadata probe answers as already in the cloud at [itemAtPath]; null = absent.
        var itemAt: CloudItem? = null

        override fun capabilities(): Set<Capability> = setOf(Capability.Delta)
        override suspend fun authenticate() {}
        // gkrost/unidrive-cli#824: the folder was deleted in the cloud; every listing answers the typed not-found.
        var gone = false
        override suspend fun listChildren(path: String): List<CloudItem> =
            if (gone) throw ProviderException("Folder not found: $path") else childrenByPath[path] ?: children
        // A never-uploaded local file is genuinely absent on the cloud — the
        // rename/unlink ghost-probe expects a typed not-found, not a generic error.
        override suspend fun getMetadata(path: String): CloudItem {
            itemAt?.let { if (it.path == path) return it }
            throw ProviderException("Item not found: $path")
        }
        override suspend fun download(remotePath: String, destination: Path): Long = 0L
        override suspend fun downloadById(remoteId: String, remotePath: String, destination: Path): Long = 0L
        override suspend fun upload(localPath: Path, remotePath: String, existingRemoteId: String?, ifMatchETag: String?, onProgress: ((Long, Long) -> Unit)?): CloudItem = error("not used")
        override suspend fun delete(remotePath: String, ifMatchETag: String?) {
            lastDeletedPath = remotePath
            throwOnDelete?.also { throwOnDelete = null; throw it }
        }
        override suspend fun createFolder(path: String): CloudItem {
            lastCreatedFolder = path
            createdFolders.add(path)
            throwOnCreate?.also {
                if (--throwOnCreateAttempts <= 0) throwOnCreate = null
                throw it
            }
            return CloudItem(
                id = "rid-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = 0L,
                isFolder = true,
                modified = Instant.parse("2026-05-24T09:00:00Z"),
                created = null,
                hash = null,
                mimeType = null,
            )
        }
        override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem = error("not used")
        override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: org.krost.unidrive.ScanContext?): DeltaPage = DeltaPage(items = emptyList(), cursor = "cursor", hasMore = false)
        override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
    }

    private data class Env(
        val impl: HydrationImpl,
        val provider: NamespaceFakeProvider,
        val db: StateDatabase,
        val engine: MountHost,
    )

    private fun freshEnv(inMemory: Boolean = true): Env {
        val cacheRoot = TestScratch.directory("unidrive-hydration-ns-cache")
        val dbPath = TestScratch.directory("unidrive-hydration-ns-db").resolve("state.db")
        val provider = NamespaceFakeProvider()
        val db = StateDatabase(dbPath = dbPath, inMemory = inMemory) // a file for the purge, which spares a disposable database
        db.initialize()
        val syncRoot = TestScratch.directory("unidrive-hydration-ns-sync")
        val engine = testHost(
            provider = provider,
            db = db,
            syncRoot = syncRoot,
            cacheRoot = cacheRoot,
        )
        val hydration = HydrationImpl(syncEngine = engine, stateDb = db)
        return Env(hydration, provider, db, engine)
    }

    // gkrost/unidrive-cli#445: mkdir -p.
    @Test
    fun mkdirParents_makes_every_missing_folder_above_and_answers_existed_the_second_time() = runTest {
        val (impl, provider, db) = freshEnv()

        assertEquals(MkdirResult.Ok, impl.mkdirParents("/a/b/c"))

        assertEquals(listOf("/a", "/a/b", "/a/b/c"), provider.createdFolders)
        assertTrue(listOf("/a", "/a/b", "/a/b/c").all { db.getEntry(it)?.isFolder == true })
        assertEquals(MkdirResult.Existed, impl.mkdirParents("/a/b/c"))
        assertEquals(MkdirResult.Existed, impl.mkdirParents("/a/b"))
        assertEquals(3, provider.createdFolders.size, "the provider is not asked again for a folder that is there")
    }

    @Test
    fun mkdirParents_refuses_a_file_at_the_path_or_above_it() = runTest {
        val (impl, provider, db) = freshEnv()
        db.upsertEntry(
            org.krost.unidrive.sync.model.SyncEntry(
                path = "/f", remoteId = "rid-f", remoteHash = null, remoteSize = 1L, remoteModified = Instant.parse("2026-05-24T09:00:00Z"), localMtime = null, localSize = null,
                isFolder = false, isPinned = false, isHydrated = false, lastSynced = Instant.parse("2026-05-24T09:00:00Z"),
            ),
        )

        assertEquals(MkdirResult.Failed(HydrationError.PathIsFile), impl.mkdirParents("/f"))
        assertEquals(MkdirResult.Failed(HydrationError.PathIsFile), impl.mkdirParents("/f/sub"))
        assertTrue(provider.createdFolders.isEmpty())
    }

    @Test
    fun mkdirParents_of_two_paths_under_one_parent_makes_the_parent_once() = runTest {
        val (impl, provider, _) = freshEnv()

        val results = listOf("/p/x", "/p/y", "/p/x").map { async { impl.mkdirParents(it) } }.awaitAll()

        assertTrue(results.all { it == MkdirResult.Ok || it == MkdirResult.Existed }, results.toString())
        assertEquals(listOf("/p", "/p/x", "/p/y"), provider.createdFolders.sorted())
    }

    @Test
    fun plain_mkdir_is_unchanged_and_asks_the_provider_even_for_a_folder_that_is_there() = runTest {
        val (impl, provider, _) = freshEnv()

        assertEquals(MkdirResult.Ok, impl.mkdir("/dup"))
        assertEquals(MkdirResult.Ok, impl.mkdir("/dup"))

        assertEquals(listOf("/dup", "/dup"), provider.createdFolders)
    }

    @Test
    fun mkdir_creates_folder_on_provider_and_inserts_state_db_row() = runTest {
        val (impl, provider, stateDb) = freshEnv()

        val result = impl.mkdir("/foo")

        assertEquals(MkdirResult.Ok, result)
        assertEquals("/foo", provider.lastCreatedFolder)

        val entry = stateDb.getEntry("/foo")
        assertTrue(entry != null && entry.isFolder)
    }

    @Test
    fun unlink_refuses_folder_path_with_PathIsFolder() = runTest {
        val (impl, _, stateDb) = freshEnv()

        // Pre-populate a folder row.
        stateDb.upsertEntry(
            SyncEntry(
                path = "/foo",
                remoteId = "rid-foo",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )

        val result = impl.unlink("/foo")

        assertEquals(UnlinkResult.PathIsFolder, result)
    }

    @Test
    fun rmdir_refuses_file_path_with_PathIsFile() = runTest {
        val (impl, _, stateDb) = freshEnv()

        // Pre-populate a file row.
        stateDb.upsertEntry(
            SyncEntry(
                path = "/foo.txt",
                remoteId = "rid-foo",
                remoteHash = "hash",
                remoteSize = 100L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )

        val result = impl.rmdir("/foo.txt")

        assertEquals(RmdirResult.PathIsFile, result)
    }

    // gkrost/unidrive-cli#452: the provider's own answer classifies a failed folder create. The free-text match this
    // replaced ("404" or "not found" in the message) answered ENOENT for anything whose text mentioned them — a
    // OneDrive body embeds the response (request ids, quoted names), so a 409, a 429 or a 503 could break mkdir -p.
    @Test
    fun mkdir_classifies_parent_gone_by_the_provider_answer_not_the_message_text() = runTest {
        // OneDrive: a 404 on the create (GraphApiException carries the status).
        val (impl1, provider1, _) = freshEnv()
        provider1.throwOnCreate = ProviderException("Create folder failed: 404 Not Found - The resource could not be found.", httpStatus = 404)
        assertEquals(MkdirResult.ParentNotFound, impl1.mkdir("/missing/child"))

        // Internxt wording: ProviderException("Folder not found: <seg> in <path>")
        val (impl2, provider2, _) = freshEnv()
        provider2.throwOnCreate = ProviderException("Folder not found: missing in /missing/child")
        assertEquals(MkdirResult.ParentNotFound, impl2.mkdir("/missing/child"))

        // The local-directory provider's answer for a missing parent.
        val (impl3, provider3, _) = freshEnv()
        provider3.throwOnCreate = java.io.FileNotFoundException("/missing")
        assertEquals(MkdirResult.ParentNotFound, impl3.mkdir("/missing/child"))

        // A 503 whose body happens to mention "404" (a request id can): an error, not the parent gone. The mount's own
        // ladder (gkrost/unidrive-cli#1211) absorbs a one-shot 503, so the refusal persists through its whole bound.
        val (impl4, provider4, _) = freshEnv()
        provider4.throwOnCreate = ProviderException("503 Service Unavailable (request-id 404aabbc)", httpStatus = 503)
        provider4.throwOnCreateAttempts = 3
        val refused = impl4.mkdir("/flaky")
        assertTrue(refused is MkdirResult.Failed, "a 503 mentioning 404 is a failure, not parent_not_found: $refused")
    }

    // A 409 nameAlreadyExists is "the name is taken": the folder is already in the cloud. Its row is adopted, so the
    // client answered existed can fill the folder, and the answer is existed, not an error or ENOENT.
    @Test
    fun mkdir_answers_existed_and_adopts_the_row_when_the_create_is_refused_with_409() = runTest {
        val (impl, provider, db) = freshEnv()
        provider.throwOnCreate = ProviderException("Create folder failed: 409 nameAlreadyExists (request-id 404aabbc)", httpStatus = 409)
        provider.itemAt = CloudItem(
            id = "rid-/dup", name = "dup", path = "/dup", size = 0L, isFolder = true,
            modified = Instant.parse("2026-05-24T09:00:00Z"), created = null, hash = null, mimeType = null,
        )

        assertEquals(MkdirResult.Existed, impl.mkdir("/dup"))
        val row = db.getEntry("/dup")
        assertTrue(row != null && row.isFolder, "the folder's row is adopted")
        assertEquals("rid-/dup", row.remoteId, "the row names the folder the drive has")
    }

    // A folder the state.db already tracks with its id, created once more over the drive's 409: the row stands, the
    // answer is existed, nothing is adopted twice.
    @Test
    fun mkdir_of_a_tracked_folder_refused_with_409_answers_existed_without_touching_the_row() = runTest {
        val (impl, provider, db) = freshEnv()
        db.upsertEntry(
            org.krost.unidrive.sync.model.SyncEntry(
                path = "/dup", remoteId = "rid-/dup", remoteHash = null, remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"), localMtime = null, localSize = null,
                isFolder = true, isPinned = false, isHydrated = false, lastSynced = Instant.parse("2026-05-24T09:00:00Z"),
            ),
        )
        provider.throwOnCreate = ProviderException("Create folder failed: 409 nameAlreadyExists", httpStatus = 409)
        provider.itemAt = CloudItem(
            id = "rid-/dup", name = "dup", path = "/dup", size = 0L, isFolder = true,
            modified = Instant.parse("2026-05-24T09:00:00Z"), created = null, hash = null, mimeType = null,
        )

        assertEquals(MkdirResult.Existed, impl.mkdir("/dup"))
        assertEquals("rid-/dup", db.getEntry("/dup")?.remoteId)
    }

    // A 409 because a FILE holds the name: not the folder's answer to give — path_is_file.
    @Test
    fun mkdir_refused_with_409_for_a_file_at_the_path_answers_path_is_file() = runTest {
        val (impl, provider, _) = freshEnv()
        provider.throwOnCreate = ProviderException("Create folder failed: 409 nameAlreadyExists", httpStatus = 409)
        provider.itemAt = CloudItem(
            id = "rid-/taken", name = "taken", path = "/taken", size = 5L, isFolder = false,
            modified = Instant.parse("2026-05-24T09:00:00Z"), created = null, hash = null, mimeType = null,
        )

        assertEquals(MkdirResult.Failed(HydrationError.PathIsFile), impl.mkdir("/taken"))
    }

    @Test
    fun unlink_of_never_uploaded_row_skips_provider_and_succeeds() = runTest {
        val (impl, provider, stateDb) = freshEnv()

        // A file created through the mount but not yet uploaded: state.db row
        // with remoteId = null (stored as a `local:` synthetic, surfaced back
        // as null). It only ever existed locally.
        stateDb.upsertEntry(
            SyncEntry(
                path = "/draft.txt",
                remoteId = null,
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = null,
                localMtime = Instant.now().toEpochMilli(),
                localSize = 0L,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            ),
        )
        val result = impl.unlink("/draft.txt")

        assertEquals(UnlinkResult.Ok, result, "rm of a never-uploaded file must succeed, not EIO")
        assertEquals(
            null,
            provider.lastDeletedPath,
            "provider.delete must NOT be called for a never-uploaded file (would 404)",
        )
        assertEquals(null, stateDb.getEntry("/draft.txt"), "row must no longer be alive")
        // Hard-delete, not tombstone: a never-uploaded file has no cloud
        // counterpart, so leaving a TRASHED tombstone would grow sync_entries
        // unboundedly under create/delete temp-file churn. The row must be gone
        // from the table entirely (no row of ANY status at that path).
        assertEquals(
            emptyList<SyncEntry>(),
            stateDb.recovery.allEntriesAnyStatus().filter { it.path == "/draft.txt" },
            "never-uploaded unlink must hard-delete the row, leaving no tombstone",
        )
    }

    @Test
    fun unlink_of_uploaded_row_does_call_provider_delete() = runTest {
        // Contrast case: a normally-synced file (real remoteId) still routes
        // through the provider delete — the skip is scoped strictly to the
        // remoteId == null case.
        val (impl, provider, stateDb) = freshEnv()
        stateDb.upsertEntry(
            SyncEntry(
                path = "/synced.txt",
                remoteId = "rid-synced",
                remoteHash = "hash",
                remoteSize = 4L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )

        val result = impl.unlink("/synced.txt")

        assertEquals(UnlinkResult.Ok, result)
        assertEquals("/synced.txt", provider.lastDeletedPath, "uploaded file must hit provider.delete")
    }

    @Test
    fun unlink_treats_remote_already_gone_404_as_success() = runTest {
        // Guards: rm of a stale (already-deleted-on-cloud) file must return Ok,
        // not EIO. The row must be tombstoned so the reconciler tracks the deletion.
        // Uses the typed resolution-error shape (ProviderException with "Folder not found: "
        // prefix) that InternxtProvider.resolveFolder emits when a parent is gone.
        val (impl, provider, stateDb) = freshEnv()
        stateDb.upsertEntry(
            SyncEntry(
                path = "/gone.txt",
                remoteId = "rid-gone",
                remoteHash = "hash",
                remoteSize = 10L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider.throwOnDelete = ProviderException("Folder not found: gone in /gone.txt")

        val result = impl.unlink("/gone.txt")

        assertEquals(UnlinkResult.Ok, result, "rm of already-gone remote file must succeed, not EIO")
        // Row must be tombstoned (status DELETED) — getEntry returns null (alive view), but
        // the tombstone is present so the reconciler can track the cloud deletion.
        assertEquals(null, stateDb.getEntry("/gone.txt"), "row must no longer be alive after unlink")
        val tombstone = stateDb.recovery.allEntriesAnyStatus().find { it.path == "/gone.txt" }
        assertTrue(tombstone != null, "a DELETED tombstone must remain for reconciler tracking")
    }

    @Test
    fun unlink_does_not_swallow_5xx_mentioning_404_in_message() = runTest {
        // Guards: codex P2 — a ProviderException whose MESSAGE contains "404" or
        // "not found" but does NOT carry a recognised typed not-found prefix must
        // surface as Failed, not Ok. Proves the free-text misclassification hole is closed.
        val (impl, provider, stateDb) = freshEnv()
        stateDb.upsertEntry(
            SyncEntry(
                path = "/live.txt",
                remoteId = "rid-live",
                remoteHash = "hash",
                remoteSize = 10L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        // 502 proxy error whose body contains both "404" and "not found" —
        // old free-text check would have returned Ok and tombstoned a live file.
        provider.throwOnDelete = ProviderException("502 Bad Gateway: upstream /live.txt not found (404)")

        val result = impl.unlink("/live.txt")

        assertTrue(result is UnlinkResult.Failed, "5xx with '404' in message must be Failed, not Ok")
        assertTrue(stateDb.getEntry("/live.txt") != null, "row must remain alive — 5xx must not tombstone a live file")
    }

    @Test
    fun unlink_does_not_mask_non_notfound_errors() = runTest {
        // Guards: idempotent-on-gone must NOT become swallow-all-errors.
        // A real server error (5xx, auth, throttle) must surface as Failed, not Ok.
        // The row must remain alive — a real error leaves the file in an unknown state.
        val (impl, provider, stateDb) = freshEnv()
        stateDb.upsertEntry(
            SyncEntry(
                path = "/real-error.txt",
                remoteId = "rid-real",
                remoteHash = "hash",
                remoteSize = 10L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider.throwOnDelete = ProviderException("500 Internal Server Error")

        val result = impl.unlink("/real-error.txt")

        assertTrue(result is UnlinkResult.Failed, "5xx error must surface as Failed, not Ok")
        assertTrue(stateDb.getEntry("/real-error.txt") != null, "row must remain alive after a real error")
    }

    @Test
    fun rmdir_treats_remote_already_gone_404_as_success() = runTest {
        // Guards: rm -d of a folder whose cloud copy is already gone must return Ok.
        // "Not empty" errors must NOT be masked — they are a distinct failure class.
        val (impl, provider, stateDb) = freshEnv()
        stateDb.upsertEntry(
            SyncEntry(
                path = "/gone-dir",
                remoteId = "rid-gone-dir",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider.throwOnDelete = ProviderException("Folder not found: gone-dir in /gone-dir")

        val result = impl.rmdir("/gone-dir")

        assertEquals(RmdirResult.Ok, result, "rmdir of already-gone remote folder must succeed, not EIO")
        assertEquals(null, stateDb.getEntry("/gone-dir"), "row must no longer be alive after rmdir")
        // "not empty" must still fail — not-found idempotency must not swallow a different error class
        val (impl2, provider2, stateDb2) = freshEnv()
        stateDb2.upsertEntry(
            SyncEntry(
                path = "/nonempty-dir",
                remoteId = "rid-nonempty",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider2.throwOnDelete = RuntimeException("Folder not empty")
        assertEquals(RmdirResult.NotEmpty("provider_not_empty"), impl2.rmdir("/nonempty-dir"), "not-empty must not be swallowed as gone")
    }

    @Test
    fun rmdir_detects_provider_not_empty_substring() = runTest {
        // OneDrive wording
        val (impl1, provider1, stateDb1) = freshEnv()
        stateDb1.upsertEntry(
            SyncEntry(
                path = "/foo",
                remoteId = "rid-foo",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider1.throwOnDelete = RuntimeException("OneDrive responded 409 Conflict: Folder not empty")
        assertEquals(RmdirResult.NotEmpty("provider_not_empty"), impl1.rmdir("/foo"))

        // Internxt wording
        val (impl2, provider2, stateDb2) = freshEnv()
        stateDb2.upsertEntry(
            SyncEntry(
                path = "/foo",
                remoteId = "rid-foo",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        provider2.throwOnDelete = RuntimeException("Internxt API: cannot delete non-empty folder")
        assertEquals(RmdirResult.NotEmpty("provider_not_empty"), impl2.rmdir("/foo"))
    }

    @Test
    fun rmdir_preserves_cache_and_rows_when_a_live_child_was_not_observed() = runTest {
        val env = freshEnv()
        assertEquals(MkdirResult.Ok, env.impl.mkdir("/dir"))
        env.provider.children = listOf(
            CloudItem("new-child", "new.txt", "/dir/new.txt", 5L, false, Instant.now(), null, null, null),
        )
        val cached = env.engine.resolveCachePath("/dir/old.txt")
        Files.createDirectories(cached.parent)
        Files.writeString(cached, "cached bytes")

        for (recursive in listOf(false, true)) {
            assertEquals(RmdirResult.NotEmpty("remote_unobserved", "/dir/new.txt"), env.impl.rmdir("/dir", recursive = recursive))
        }
        assertEquals(null, env.provider.lastDeletedPath)
        assertTrue(env.db.getEntry("/dir") != null)
        assertEquals("cached bytes", Files.readString(cached))
    }

    @Test
    fun rmdir_maps_typed_FolderNotEmpty_to_NotEmpty() = runTest {
        // The typed signal must map to ENOTEMPTY regardless of the message text:
        // a provider raising FolderNotEmptyException (even with a message that
        // contains none of the substrings the fallback matcher looks for) is
        // surfaced as NotEmpty, not Failed.
        val env = freshEnv()
        env.db.upsertEntry(
            SyncEntry(
                path = "/typed-dir",
                remoteId = "rid-typed",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        env.provider.throwOnDelete =
            org.krost.unidrive.FolderNotEmptyException("Verzeichnis nicht leer")

        assertEquals(RmdirResult.NotEmpty("provider_not_empty"), env.impl.rmdir("/typed-dir"))
    }

    @Test
    fun unlink_evicts_hydration_cache_file() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(
            SyncEntry(
                path = "/cached.txt",
                remoteId = "rid-cached",
                remoteHash = "hash",
                remoteSize = 5L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = Instant.now(),
            ),
        )
        val cacheFile = env.engine.resolveCachePath("/cached.txt")
        Files.createDirectories(cacheFile.parent)
        Files.writeString(cacheFile, "stale")
        assertTrue(Files.exists(cacheFile), "precondition: cache file must exist before unlink")

        val result = env.impl.unlink("/cached.txt")

        assertEquals(UnlinkResult.Ok, result)
        assertTrue(
            Files.notExists(cacheFile),
            "unlink must evict the hydration-cache file so stale bytes do not linger",
        )
    }

    @Test
    fun rmdir_evicts_hydration_cache_subtree() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(
            SyncEntry(
                path = "/cdir",
                remoteId = "rid-cdir",
                remoteHash = null,
                remoteSize = 0L,
                remoteModified = Instant.parse("2026-05-24T09:00:00Z"),
                localMtime = null,
                localSize = null,
                isFolder = true,
                isPinned = false,
                isHydrated = false,
                lastSynced = Instant.now(),
            ),
        )
        // Populate the folder's cache subtree with a nested hydrated file.
        val nested = env.engine.resolveCachePath("/cdir/sub/file.bin")
        Files.createDirectories(nested.parent)
        Files.writeString(nested, "bytes")
        val cacheDir = env.engine.resolveCachePath("/cdir")
        assertTrue(Files.exists(cacheDir), "precondition: cache subtree must exist before rmdir")

        val result = env.impl.rmdir("/cdir")

        assertEquals(RmdirResult.Ok, result)
        assertTrue(
            Files.notExists(cacheDir),
            "rmdir must recursively evict the folder's hydration-cache subtree",
        )
    }

    // ── archive#1035: a plain rmdir is strict, a whole tree needs the recursive opt-in ──

    private fun row(
        path: String,
        remoteId: String?,
        isFolder: Boolean = false,
        isHydrated: Boolean = !isFolder,
        editBase: String? = null,
        lastSynced: Instant = Instant.now(),
    ) = SyncEntry(
        path = path,
        remoteId = remoteId,
        remoteHash = null,
        remoteSize = if (isFolder) 0L else 5L,
        remoteModified = Instant.parse("2026-10-20T09:00:00Z"),
        localMtime = null,
        localSize = null,
        isFolder = isFolder,
        isPinned = false,
        isHydrated = isHydrated,
        lastSynced = lastSynced,
        editBase = editBase,
    )

    private fun Env.cacheBytes(path: String): Path =
        engine.resolveCachePath(path).also {
            Files.createDirectories(it.parent)
            Files.writeString(it, "bytes")
        }

    // A hydrated file as the mount leaves it: the cache copy written first, then the row that records its stamp as the
    // baseline (MountEngine's hydrate does exactly this), so the copy is clean.
    // [syncedAt]: when the row was written from the cloud (gkrost/unidrive-cli#824's lag window reads it); the copy is older.
    private fun Env.syncedFile(path: String, remoteId: String, syncedAt: Instant? = null): Path {
        val cached = cacheBytes(path)
        syncedAt?.let { Files.setLastModifiedTime(cached, java.nio.file.attribute.FileTime.from(it.minusSeconds(1))) }
        db.upsertEntry(
            row(path, remoteId).copy(
                localMtime = Files.getLastModifiedTime(cached).toMillis(),
                localSize = Files.size(cached),
                lastSynced = syncedAt ?: Instant.now(),
            ),
        )
        return cached
    }

    // gkrost/unidrive-cli#635: `rm -rf` through the mount: unlink each file, then the strict rmdir of the folder. The
    // listing still shows the file just trashed (it lags the trash), and the rmdir answered not_empty on its first try.
    private fun listed(row: SyncEntry) = CloudItem(
        id = row.remoteId!!,
        name = row.path.substringAfterLast('/'),
        path = row.path,
        size = row.remoteSize,
        isFolder = row.isFolder,
        modified = row.remoteModified,
        created = null,
        hash = row.remoteHash,
        mimeType = null,
    )

    // HydrationImpl's logger by default; the mount front-end's log lines keep their host's logger name, so a test
    // that reads them names the class its logger carries (the engine's).
    private inline fun <T> capturingLog(vararg loggers: Class<*>, block: () -> T): Pair<T, List<String>> {
        val names = loggers.takeIf { it.isNotEmpty() } ?: arrayOf(HydrationImpl::class.java)
        val attached = names.map { cls ->
            val logger = org.slf4j.LoggerFactory.getLogger(cls) as ch.qos.logback.classic.Logger
            val appender = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>().also { it.start() }
            logger.addAppender(appender)
            logger to appender
        }
        try {
            return block() to attached.flatMap { (_, appender) -> appender.list }.map { it.formattedMessage }
        } finally {
            attached.forEach { (logger, appender) -> logger.detachAppender(appender) }
        }
    }

    @Test
    fun rmdir_of_a_folder_just_emptied_by_unlink_succeeds_while_the_listing_still_shows_the_file() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        val file = row("/dir/a.txt", "rid-a", isHydrated = false)
        env.db.upsertEntry(file)
        env.provider.children = listOf(listed(file))

        assertEquals(UnlinkResult.Ok, env.impl.unlink("/dir/a.txt"))
        val (result, lines) = capturingLog { env.impl.rmdir("/dir") }

        assertEquals(RmdirResult.Ok, result, "refusal logged: $lines")
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertEquals(null, env.db.getEntry("/dir"))
    }

    @Test
    fun rmdir_refusal_names_its_reason_in_the_log() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/a.txt", "rid-a", isHydrated = false))
        env.provider.children = listOf(listed(row("/dir/a.txt", "rid-a", isHydrated = false)))
        val (strict, strictLines) = capturingLog { env.impl.rmdir("/dir") }
        assertEquals(RmdirResult.NotEmpty("alive_descendants"), strict)
        assertTrue(
            strictLines.any { it == "rmdir of /dir refused: not_empty reason=alive_descendants recursive=false" },
            "lines: $strictLines",
        )

        val other = freshEnv()
        other.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        other.provider.children = listOf(listed(row("/dir/new.txt", "rid-new")))
        val (snapshot, snapshotLines) = capturingLog { other.impl.rmdir("/dir") }
        assertEquals(RmdirResult.NotEmpty("remote_unobserved", "/dir/new.txt"), snapshot)
        assertTrue(
            snapshotLines.any {
                it == "rmdir of /dir refused: not_empty reason=remote_unobserved recursive=false child=/dir/new.txt"
            },
            "lines: $snapshotLines",
        )
    }

    @Test
    fun rmdir_refuses_a_folder_with_a_never_uploaded_child_before_any_provider_call() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/new.txt", remoteId = null)) // created in the mount, upload not done (no slot: it failed)
        val only = env.cacheBytes("/dir/new.txt")

        val result = env.impl.rmdir("/dir")

        assertEquals(RmdirResult.NotEmpty("alive_descendants"), result)
        assertEquals(null, env.provider.lastDeletedPath, "nothing may be deleted in the cloud")
        assertTrue(env.db.getEntry("/dir/new.txt") != null, "the child row stays")
        assertTrue(Files.exists(only), "the cache file is the only copy of the never-uploaded bytes and must stay")
    }

    @Test
    fun rmdir_refuses_a_folder_with_a_synced_child_without_the_opt_in() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/a.txt", "rid-a"))
        env.provider.children = listOf(listed(row("/dir/a.txt", "rid-a")))

        assertEquals(RmdirResult.NotEmpty("alive_descendants"), env.impl.rmdir("/dir"))
        assertEquals(null, env.provider.lastDeletedPath)
    }

    // ── gkrost/unidrive-cli#824: a stale view of a folder the cloud already emptied or deleted settles, never more ──

    // Written from the cloud well outside the settle's lag window (the #824 case: 52 s).
    private val settled: Instant get() = Instant.now().minusSeconds(52)

    @Test
    fun rmdir_is_not_blocked_by_a_stale_row_whose_child_is_gone_in_the_cloud() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
        val cached = env.syncedFile("/dir/a.txt", "rid-a", settled)
        env.provider.children = emptyList() // another client deleted a.txt; the poll has not seen it yet

        val (result, lines) = capturingLog { env.impl.rmdir("/dir") }

        assertEquals(RmdirResult.Ok, result, "lines: $lines")
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertEquals(null, env.db.getEntry("/dir/a.txt"))
        assertEquals(null, env.db.getEntry("/dir"))
        assertTrue(Files.notExists(cached), "the stale row's cache copy goes as a refresh's reap evicts it")
    }

    @Test
    fun rmdir_still_refuses_an_unobserved_live_child_after_settling_stale_rows() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
        env.syncedFile("/dir/a.txt", "rid-a", settled)
        env.provider.children = listOf(listed(row("/dir/new.txt", "rid-new")))

        assertEquals(RmdirResult.NotEmpty("remote_unobserved", "/dir/new.txt"), env.impl.rmdir("/dir"))
        assertEquals(null, env.provider.lastDeletedPath, "nothing may be deleted in the cloud")
        assertTrue(env.db.getEntry("/dir") != null, "the folder row stays")
    }

    @Test
    fun rmdir_settle_never_reaps_a_row_with_unsynced_bytes_an_open_handle_or_no_cloud_id() = runTest {
        for (folderGone in listOf(false, true)) {
            // Each set-up leaves the row of /dir/a.txt and answers its cache copy.
            for ((name, setUp) in listOf<Pair<String, Env.() -> Path>>(
                "an edit that failed to upload" to {
                    db.upsertEntry(row("/dir/a.txt", "rid-a", editBase = "base-hash", lastSynced = settled)); cacheBytes("/dir/a.txt")
                },
                "a never-uploaded file" to { db.upsertEntry(row("/dir/a.txt", remoteId = null, lastSynced = settled)); cacheBytes("/dir/a.txt") },
                "a clean file open for write" to {
                    syncedFile("/dir/a.txt", "rid-a", settled).also {
                        impl.openSets["conn"] = java.util.concurrent.ConcurrentHashMap(mapOf("wh-1" to "/dir/a.txt"))
                    }
                },
            )) {
                val env = freshEnv()
                env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
                val only = env.setUp()
                val child = env.db.getEntry("/dir/a.txt")!!
                env.provider.gone = folderGone

                val result = env.impl.rmdir("/dir")

                val label = "$name, folder gone=$folderGone"
                assertEquals(RmdirResult.NotEmpty("alive_descendants"), result, label)
                assertEquals(null, env.provider.lastDeletedPath, "$label: nothing may be deleted in the cloud")
                assertTrue(env.db.getEntry(child.path) != null, "$label: the row stays")
                assertTrue(env.db.getEntry("/dir") != null, "$label: the folder row stays")
                assertTrue(Files.exists(only), "$label: the cache copy stays")
            }
        }
    }

    @Test
    fun rmdir_of_a_folder_already_gone_in_the_cloud_answers_ok_and_leaves_no_rows() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
        env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true, lastSynced = settled))
        val cached = env.syncedFile("/dir/sub/a.txt", "rid-a", settled)
        env.provider.gone = true

        assertEquals(RmdirResult.Ok, env.impl.rmdir("/dir"))
        assertEquals(null, env.provider.lastDeletedPath, "a folder gone in the cloud needs no delete")
        assertEquals(null, env.db.getEntry("/dir"))
        assertTrue(!env.db.hasEntriesBelow("/dir/"), "no row is left below the folder")
        assertTrue(Files.notExists(cached))
    }

    @Test
    fun rmdir_of_a_rowless_folder_already_gone_in_the_cloud_answers_ok_and_leaves_no_rows() = runTest {
        val env = freshEnv()
        env.syncedFile("/dir/a.txt", "rid-a", settled) // the folder's row went with an earlier delete that kept this one
        env.provider.gone = true

        assertEquals(RmdirResult.Ok, env.impl.rmdir("/dir"))
        assertEquals(null, env.provider.lastDeletedPath)
        assertTrue(!env.db.hasEntriesBelow("/dir/"), "no row is left below the folder")

        val present = freshEnv()
        present.syncedFile("/dir/a.txt", "rid-a", settled)
        assertEquals(RmdirResult.NotEmpty("alive_descendants"), present.impl.rmdir("/dir"), "a folder still in the cloud is not settled rowless")
        assertTrue(present.db.getEntry("/dir/a.txt") != null)
    }

    @Test
    fun rmdir_settle_is_deferred_for_a_row_written_from_the_cloud_inside_the_lag_window() = runTest {
        for (folderGone in listOf(false, true)) {
            val env = freshEnv()
            env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
            val cached = env.syncedFile("/dir/a.txt", "rid-a", Instant.now().minusSeconds(2)) // a listing may not show it yet
            env.provider.gone = folderGone

            assertEquals(RmdirResult.NotEmpty("alive_descendants"), env.impl.rmdir("/dir"), "folder gone=$folderGone")
            assertEquals(null, env.provider.lastDeletedPath, "folder gone=$folderGone: nothing may be deleted in the cloud")
            assertTrue(env.db.getEntry("/dir/a.txt") != null, "folder gone=$folderGone: the row stays")
            assertTrue(Files.exists(cached), "folder gone=$folderGone: the cache copy stays")
        }
    }

    @Test
    fun rmdir_of_a_folder_gone_in_the_cloud_is_deferred_while_its_own_row_is_inside_the_lag_window() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = Instant.now().minusSeconds(2)))
        env.syncedFile("/dir/a.txt", "rid-a", settled)
        env.provider.gone = true // the not-found may lag the folder's own create elsewhere

        assertEquals(RmdirResult.NotEmpty("alive_descendants"), env.impl.rmdir("/dir"))
        assertTrue(env.db.getEntry("/dir") != null, "the folder row stays")
    }

    @Test
    fun rmdir_settle_lag_window_is_exclusive_at_its_edge() {
        val now = Instant.parse("2026-11-19T12:00:00Z")
        val window = RmdirStaleRowSettle.SETTLE_LISTING_LAG_WINDOW
        val atEdge = row("/dir/edge.txt", "rid-edge", lastSynced = now.minus(window))
        val justInside = row("/dir/inside.txt", "rid-inside", lastSynced = now.minus(window).plusMillis(1))

        assertEquals(null, RmdirStaleRowSettle.insideLagWindow(listOf(atEdge), now), "a row exactly the window old settles")
        assertEquals(justInside, RmdirStaleRowSettle.insideLagWindow(listOf(atEdge, justInside), now))
        assertEquals(java.time.Duration.ofSeconds(10), window)
    }

    // ── gkrost/unidrive-cli#853: a listed ghost whose row the engine itself holds as DELETED must not refuse forever ──

    @Test
    fun rmdir_recursive_passes_over_a_listed_child_whose_row_the_engine_holds_as_deleted() = runTest {
        // The cloud's own delta deleted pic.jpg days ago (the reap tombstones it without a mount delete, so the
        // own-delete receipt misses it), and the provider's listing still names it below /dir/sub. hydration.list
        // answers from the alive view, so the client never sees the ghost and has nothing to unlink: the guard
        // passes it over instead of refusing the tree forever.
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
        env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true, lastSynced = settled))
        env.db.upsertEntry(row("/dir/sub/pic.jpg", "rid-pic", lastSynced = settled))
        env.db.markDeleted("/dir/sub/pic.jpg")
        env.provider.childrenByPath = mapOf(
            "/dir" to listOf(listed(row("/dir/sub", "rid-sub", isFolder = true))),
            "/dir/sub" to listOf(listed(row("/dir/sub/pic.jpg", "rid-pic"))),
        )

        val (result, lines) = capturingLog { env.impl.rmdir("/dir", recursive = true) }

        assertEquals(RmdirResult.Ok, result, "lines: $lines")
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertEquals(null, env.db.getEntry("/dir"), "the tree's rows are tombstoned with the folder")
        assertEquals(null, env.db.getEntry("/dir/sub"))
    }

    @Test
    fun plain_rmdir_of_the_ghosts_parent_passes_over_the_deleted_row_too() = runTest {
        // The children-first fallback's last move: the client listed /dir/sub (the ghost is not in the alive view),
        // found nothing to unlink, and the plain rmdir meets the same guard with the same ghost.
        val env = freshEnv()
        env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true, lastSynced = settled))
        env.db.upsertEntry(row("/dir/sub/pic.jpg", "rid-pic", lastSynced = settled))
        env.db.markDeleted("/dir/sub/pic.jpg")
        env.provider.childrenByPath = mapOf("/dir/sub" to listOf(listed(row("/dir/sub/pic.jpg", "rid-pic"))))

        val result = env.impl.rmdir("/dir/sub")

        assertEquals(RmdirResult.Ok, result)
        assertEquals("/dir/sub", env.provider.lastDeletedPath)
        assertEquals(null, env.db.getEntry("/dir/sub"))
    }

    @Test
    fun a_ghost_whose_tombstone_outlived_the_retention_refuses_the_folder_delete_and_deletes_nothing() = runTest {
        // gkrost/unidrive-cli#607, owner decision 2026-11-30 (P4a): tombstones go after 30 days. A provider that still lists the
        // item after that brings back the refusal from before #853: the folder delete refuses, it never deletes on a guess.
        val env = freshEnv(inMemory = false)
        env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true, lastSynced = settled))
        env.db.upsertEntry(row("/dir/sub/pic.jpg", "rid-pic", lastSynced = settled))
        env.db.markDeleted("/dir/sub/pic.jpg")
        val aged = Instant.now().minus(java.time.Duration.ofDays(DEFAULT_TOMBSTONE_RETENTION_DAYS + 1L))
        env.db.upsertEntry(env.db.recovery.getEntryByRemoteIdAnyStatus("rid-pic")!!.copy(lastSynced = aged))
        assertEquals(1, env.db.purgeExpiredTombstones(DEFAULT_TOMBSTONE_RETENTION_DAYS), "precondition: the tombstone is purged")
        env.provider.childrenByPath = mapOf("/dir/sub" to listOf(listed(row("/dir/sub/pic.jpg", "rid-pic"))))

        val result = env.impl.rmdir("/dir/sub")

        assertEquals(RmdirResult.NotEmpty("remote_unobserved", "/dir/sub/pic.jpg"), result)
        assertTrue(env.provider.lastDeletedPath != "/dir/sub", "nothing is deleted in the cloud")
    }

    @Test
    fun the_whole_listing_windows_refusal_names_the_listing_that_lets_the_rmdir_through() = runTest {
        // A delta indexed the child after the client's last whole listing of /dir: the refusal stays, and its log
        // says which listing clears it — the folder's own (a listing of the child's parent never re-arms the window).
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true, lastSynced = settled))
        env.provider.children = emptyList()
        val listed = env.impl.list("/dir")
        assertTrue(listed is ListResult.Ok && listed.complete == true, "precondition: the folder was listed whole")
        env.db.upsertEntry(row("/dir/new.txt", "rid-new", isHydrated = false, lastSynced = Instant.now().plusSeconds(5)))

        val (result, lines) = capturingLog(SyncEngine::class.java) { env.impl.rmdir("/dir", recursive = true) }

        assertEquals(RmdirResult.NotEmpty("remote_unobserved", "/dir/new.txt"), result)
        assertTrue(
            lines.any { it.startsWith("#853:") && it.contains("/dir") },
            "the log names the folder's own whole listing as the one that clears it: lines: $lines",
        )
    }

    @Test
    fun rmdir_recursive_deletes_a_synced_tree() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true))
        val cached = env.syncedFile("/dir/sub/a.txt", "rid-a")

        val result = env.impl.rmdir("/dir", recursive = true)

        assertEquals(RmdirResult.Ok, result)
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertEquals(null, env.db.getEntry("/dir/sub/a.txt"), "the subtree's rows are tombstoned with the folder")
        assertTrue(Files.notExists(cached), "a synced file's cache copy goes with the folder")
    }

    @Test
    fun rmdir_recursive_refuses_while_a_file_below_has_bytes_only_this_computer_holds() = runTest {
        for ((name, child) in listOf(
            "a never-uploaded file" to row("/dir/sub/new.txt", remoteId = null),
            "an edit that failed to upload" to row("/dir/sub/new.txt", "rid-new", editBase = "base-hash"),
        )) {
            val env = freshEnv()
            env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
            env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true))
            env.db.upsertEntry(child)
            val only = env.cacheBytes(child.path)

            val result = env.impl.rmdir("/dir", recursive = true)

            assertEquals(RmdirResult.NotEmpty("unsynced_bytes", child.path), result, name)
            assertEquals(null, env.provider.lastDeletedPath, "$name: nothing may be deleted in the cloud")
            assertTrue(env.db.getEntry(child.path) != null, "$name: the row stays")
            assertTrue(Files.exists(only), "$name: the only copy of the bytes stays")
        }
    }

    @Test
    fun rmdir_refuses_a_folder_whose_child_lies_below_a_missing_intermediate_folder_row() = runTest {
        // Rows /dir and /dir/sub/file.txt, no row /dir/sub: listDirectChildren("/dir") is empty, the folder is not.
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        val cached = env.syncedFile("/dir/sub/file.txt", "rid-file")
        env.provider.children = listOf(listed(env.db.getEntry("/dir/sub/file.txt")!!))

        assertEquals(RmdirResult.NotEmpty("alive_descendants"), env.impl.rmdir("/dir"))
        assertEquals(null, env.provider.lastDeletedPath, "nothing may be deleted in the cloud")
        assertTrue(env.db.getEntry("/dir/sub/file.txt") != null, "the row stays")
        assertTrue(Files.exists(cached), "the cache copy stays")
    }

    @Test
    fun rmdir_recursive_deletes_a_tree_with_a_missing_intermediate_folder_row() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        val cached = env.syncedFile("/dir/sub/file.txt", "rid-file")

        assertEquals(RmdirResult.Ok, env.impl.rmdir("/dir", recursive = true))
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertTrue(Files.notExists(cached))
    }

    @Test
    fun rmdir_recursive_refuses_a_synced_file_whose_cache_copy_changed_while_the_daemon_was_stopped() = runTest {
        // The replay's dirty overwrite (archive#605): no editBase, not a pending upload, but the cache copy is not the baseline.
        // Each change leaves the copy's mtime before the row's last sync, so only the baseline comparison can see it.
        val before = java.nio.file.attribute.FileTime.fromMillis(Instant.now().minusSeconds(60).toEpochMilli())
        for (change in listOf<Pair<String, (Path) -> Unit>>(
            "another size" to { p ->
                Files.writeString(p, "bytes, and then some")
                Files.setLastModifiedTime(p, before)
            },
            "the same size, another mtime" to { p ->
                Files.writeString(p, "BYTES")
                Files.setLastModifiedTime(p, before)
            },
        )) {
            val env = freshEnv()
            env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
            env.db.upsertEntry(row("/dir/sub", "rid-sub", isFolder = true))
            val cached = env.syncedFile("/dir/sub/edited.txt", "rid-edited")
            val baseline = env.db.getEntry("/dir/sub/edited.txt")!!
            assertEquals(null, baseline.editBase, "precondition: no edit mark")
            assertTrue(!baseline.isPendingUpload, "precondition: not a pending upload")
            change.second(cached)

            val result = env.impl.rmdir("/dir", recursive = true)

            assertEquals(RmdirResult.NotEmpty("unsynced_bytes", "/dir/sub/edited.txt"), result, change.first)
            assertEquals(null, env.provider.lastDeletedPath, "${change.first}: nothing may be deleted in the cloud")
            assertTrue(env.db.getEntry("/dir/sub/edited.txt") != null, "${change.first}: the row stays")
            assertTrue(Files.exists(cached), "${change.first}: the edit in the cache stays")
        }
    }

    @Test
    fun rmdir_recursive_refuses_a_synced_file_whose_cache_copy_is_newer_than_its_last_sync() = runTest {
        // The reap's rule: a baseline-less row (an old one) whose cache copy was written after the row was.
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        // The last sync a minute back, not "now": Linux stamps a file from a coarse clock that can lag Instant.now() by a
        // few milliseconds, and a copy written right after an Instant.now() row then looked older than the row (red on CI).
        env.db.upsertEntry(row("/dir/old.txt", "rid-old").copy(lastSynced = Instant.now().minusSeconds(60)))
        val cached = env.cacheBytes("/dir/old.txt")

        assertEquals(RmdirResult.NotEmpty("unsynced_bytes", "/dir/old.txt"), env.impl.rmdir("/dir", recursive = true))
        assertEquals(null, env.provider.lastDeletedPath)
        assertTrue(Files.exists(cached))
    }

    @Test
    fun rmdir_recursive_refuses_a_copy_the_recovery_scanner_replays_though_not_past_the_settle_stamp() = runTest {
        // `cp -p` over a landed copy, its mtime between the baseline and the settle stamp.
        val env = freshEnv()
        val baseline = Instant.now().minusSeconds(120)
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(
            row("/dir/landed.txt", "rid-landed", lastSynced = baseline.plusSeconds(60))
                .copy(localMtime = baseline.toEpochMilli(), localSize = 5),
        )
        val cached = env.cacheBytes("/dir/landed.txt")
        java.nio.file.Files.setLastModifiedTime(cached, java.nio.file.attribute.FileTime.from(baseline.plusSeconds(30)))

        assertEquals(RmdirResult.NotEmpty("unsynced_bytes", "/dir/landed.txt"), env.impl.rmdir("/dir", recursive = true))
        assertEquals(null, env.provider.lastDeletedPath)
        assertTrue(Files.exists(cached))
    }

    @Test
    fun rmdir_discarding_local_deletes_the_tree_a_local_only_file_would_refuse() = runTest {
        // gkrost/unidrive-cli#445: the caller vouches that the user deleted the local copies, so the guard above gives way.
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/old.txt", "rid-old").copy(lastSynced = Instant.now().minusSeconds(60)))
        val cached = env.cacheBytes("/dir/old.txt")
        assertEquals(RmdirResult.NotEmpty("unsynced_bytes", "/dir/old.txt"), env.impl.rmdir("/dir", recursive = true), "precondition: the guard refuses")

        assertEquals(RmdirResult.Ok, env.impl.rmdirDiscardingLocal("/dir"))
        assertEquals("/dir", env.provider.lastDeletedPath)
        assertTrue(!Files.exists(cached), "the cache copy goes with the tree")
    }

    @Test
    fun rmdir_recursive_deletes_a_cloud_only_tree_with_no_cache_copies() = runTest {
        val env = freshEnv()
        env.db.upsertEntry(row("/dir", "rid-dir", isFolder = true))
        env.db.upsertEntry(row("/dir/a.txt", "rid-a", isHydrated = false))

        assertEquals(RmdirResult.Ok, env.impl.rmdir("/dir", recursive = true))
        assertEquals("/dir", env.provider.lastDeletedPath)
    }

    // ── archive#1040 M5: Free up space (dehydrate) never deletes the only copy of an edit ──

    @Test
    fun dehydrate_keeps_a_synced_file_whose_cache_copy_changed_while_the_daemon_was_stopped() = runTest {
        // No editBase and not a pending upload: only the copy against the row's baseline shows the edit (archive#605's test).
        val before = java.nio.file.attribute.FileTime.fromMillis(Instant.now().minusSeconds(60).toEpochMilli())
        for (change in listOf<Pair<String, (Path) -> Unit>>(
            "another size" to { p ->
                Files.writeString(p, "bytes, and then some")
                Files.setLastModifiedTime(p, before)
            },
            "the same size, another mtime" to { p ->
                Files.writeString(p, "BYTES")
                Files.setLastModifiedTime(p, before)
            },
        )) {
            val env = freshEnv()
            val cached = env.syncedFile("/edited.txt", "rid-edited")
            change.second(cached)

            assertEquals(DehydrateResult.Busy, env.impl.dehydrate("/edited.txt"), change.first)
            assertTrue(Files.exists(cached), "${change.first}: the edit in the cache stays")
            assertTrue(env.db.getEntry("/edited.txt")!!.isHydrated, "${change.first}: the row stays hydrated")
        }
    }

    @Test
    fun dehydrate_keeps_a_cache_copy_newer_than_its_last_sync() = runTest {
        // The reap's rule: a baseline-less row (an old one) whose cache copy was written after the row was. The last sync
        // a minute back, not now: Linux stamps a file from a coarse clock that can lag Instant.now().
        val env = freshEnv()
        env.db.upsertEntry(row("/old.txt", "rid-old").copy(lastSynced = Instant.now().minusSeconds(60)))
        val cached = env.cacheBytes("/old.txt")

        assertEquals(DehydrateResult.Busy, env.impl.dehydrate("/old.txt"))
        assertTrue(Files.exists(cached))
    }

    @Test
    fun dehydrate_keeps_an_edit_that_failed_to_upload() = runTest {
        // The edit was noted (editBase) when it began; its upload failed and the slot is gone.
        val env = freshEnv()
        val cached = env.syncedFile("/failed.txt", "rid-failed")
        env.db.markEdited("/failed.txt", "base-hash")
        Files.writeString(cached, "edited")

        assertEquals(DehydrateResult.Busy, env.impl.dehydrate("/failed.txt"))
        assertTrue(Files.exists(cached))
    }

    @Test
    fun dehydrate_still_frees_a_clean_synced_copy() = runTest {
        val env = freshEnv()
        val cached = env.syncedFile("/clean.txt", "rid-clean")

        assertEquals(DehydrateResult.Ok, env.impl.dehydrate("/clean.txt"))
        assertTrue(Files.notExists(cached))
        assertTrue(!env.db.getEntry("/clean.txt")!!.isHydrated)
    }
}
