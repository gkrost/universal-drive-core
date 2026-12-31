package org.krost.unidrive.sync

import org.krost.unidrive.CloudItem
import org.krost.unidrive.sync.model.*
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.test.*
import org.krost.unidrive.testing.TestScratch

/**
 * Tests for XDG-user-dir locale alias resolution (archive#115).
 *
 * All tests use in-memory fake data (no live network, no host filesystem
 * dependencies): the pairs, remoteChanges and localChanges are built by hand.
 */
class XdgLocaleAliasingTest {
    private lateinit var db: StateDatabase
    private lateinit var syncRoot: Path

    @BeforeTest
    fun setUp() {
        syncRoot = TestScratch.directory("unidrive-xdg-alias-test")
        val dbPath = TestScratch.directory("unidrive-xdg-alias-db").resolve("state.db")
        db = StateDatabase(dbPath)
        db.initialize()
    }

    @AfterTest
    fun tearDown() {
        db.close()
    }

    // ── helpers ─────────────────────────────────────────────────────────────

    private fun cloudItem(
        path: String,
        isFolder: Boolean = false,
        size: Long = 0,
        hash: String? = if (isFolder) null else "abc",
    ) = CloudItem(
        id = "id-${path.replace('/', '-')}",
        name = path.substringAfterLast("/"),
        path = path,
        size = size,
        isFolder = isFolder,
        modified = Instant.parse("2026-01-01T00:00:00Z"),
        created = Instant.parse("2026-01-01T00:00:00Z"),
        hash = hash,
        mimeType = if (isFolder) null else "application/octet-stream",
    )

    /** A planner in a pass with these pairs, local name to cloud name; FolderPairing decides them in the engine. */
    private fun paired(
        vararg pairs: Pair<String, String>,
        sameContent: ((Path, CloudItem) -> Boolean?)? = null,
    ) = Reconciler(db, syncRoot, ConflictPolicy.KEEP_BOTH, sameContent = sameContent).also { it.folderPairs = { FolderPairs(pairs.toMap()) } }

    /** Create a real directory inside the syncRoot for the given relative path. */
    private fun mkLocalDir(relPath: String) {
        Files.createDirectories(syncRoot.resolve(relPath.removePrefix("/")))
    }

    /** Create a real file inside the syncRoot for the given relative path. */
    private fun mkLocalFile(relPath: String, size: Int = 42) {
        val abs = syncRoot.resolve(relPath.removePrefix("/"))
        Files.createDirectories(abs.parent)
        Files.write(abs, ByteArray(size))
    }

    // ── Test 1 ───────────────────────────────────────────────────────────────

    /**
     * Invariant: when the cloud already holds a canonical XDG folder (e.g.
     * `/Pictures`) and the local sync root contains the locale-renamed equivalent
     * (e.g. `/Bilder`), the reconciler must NOT emit a `CreateRemoteFolder` for
     * the locale name.  The local folder is adopted as the canonical cloud folder.
     *
     * Transparent-adoption model (archive#115): every action's `path` stays the REAL
     * local path (`/Bilder/...`); REMOTE-write actions carry the canonical
     * remote path out-of-band via `remoteTarget`. So a new local file under the
     * alias (`/Bilder/new.jpg`) plans an Upload with `path=/Bilder/new.jpg` and
     * `remoteTarget=/Pictures/new.jpg`. A cloud file under the canonical
     * (`/Pictures/cloud-photo.jpg`) plans a DownloadContent with `path` reverse-
     * mapped to the real local folder (`/Bilder/cloud-photo.jpg`) so the bytes
     * land in the locale-named folder, while the CloudItem keeps the canonical
     * remote path for the provider fetch.
     *
     * Pre-fix behaviour: `/Bilder` was seen as a brand-new local folder →
     * `CreateRemoteFolder("/Bilder")` emitted; `/Bilder/new.jpg` uploaded to
     * `/Bilder/new.jpg` (folder-not-found on apply).
     */
    @Test
    fun `local_locale_folder_adopts_existing_cloud_canonical_no_duplicate_mkdir`() {
        // Cloud state: /Pictures (folder) + /Pictures/cloud-photo.jpg (file)
        val remoteChanges = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
            "/Pictures/cloud-photo.jpg" to cloudItem("/Pictures/cloud-photo.jpg", size = 100),
        )

        // Local sync root: /Bilder (the German locale name for Pictures)
        //                  /Bilder/new.jpg  (a new local file to upload)
        mkLocalDir("/Bilder")
        mkLocalFile("/Bilder/new.jpg", size = 77)

        val localChanges = mapOf(
            "/Bilder" to ChangeState.NEW,
            "/Bilder/new.jpg" to ChangeState.NEW,
        )

        val reconciler = paired("Bilder" to "Pictures")

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        // (a) No CreateRemoteFolder at all for the adopted alias folder.
        val mkdirs = actions.filterIsInstance<SyncAction.CreateRemoteFolder>()
        assertTrue(
            mkdirs.none { it.path == "/Bilder" || it.path.startsWith("/Bilder/") },
            "Must NOT emit CreateRemoteFolder for the adopted alias folder; got mkdirs=${mkdirs.map { it.path }}",
        )

        // (b) The new local file uploads with real-local path + canonical remoteTarget.
        val uploads = actions.filterIsInstance<SyncAction.Upload>()
        val newUpload = uploads.find { it.path == "/Bilder/new.jpg" }
        assertNotNull(
            newUpload,
            "Upload.path must stay the real local path /Bilder/new.jpg; got uploads=${uploads.map { it.path }}",
        )
        assertEquals(
            "/Pictures/new.jpg", newUpload.remoteTarget,
            "Upload.remoteTarget must be the canonical /Pictures/new.jpg",
        )

        // (c) The cloud folder is adopted (CreatePlaceholder) at the real-local path.
        val placeholders = actions.filterIsInstance<SyncAction.CreatePlaceholder>()
        val folderPh = placeholders.find { it.path == "/Bilder" }
        assertNotNull(
            folderPh,
            "Cloud folder must be adopted as a placeholder at the real-local /Bilder; " +
                "got placeholders=${placeholders.map { it.path }}",
        )
        assertEquals(
            "/Pictures", folderPh.remoteItem.path,
            "The adopted placeholder's CloudItem keeps the canonical remote path",
        )

        // (d) The cloud file downloads to the real-local /Bilder folder, while the
        //     CloudItem keeps the canonical remote path for the provider fetch.
        val downloads = actions.filterIsInstance<SyncAction.DownloadContent>()
        val dl = downloads.find { it.path == "/Bilder/cloud-photo.jpg" }
        assertNotNull(
            dl,
            "Cloud file must download to the real-local /Bilder/cloud-photo.jpg; " +
                "got downloads=${downloads.map { it.path }}",
        )
        assertEquals(
            "/Pictures/cloud-photo.jpg", dl.remoteItem.path,
            "DownloadContent's CloudItem keeps the canonical remote path",
        )
    }

    // ── Test 2 ───────────────────────────────────────────────────────────────

    /**
     * Regression guard: when the cloud has NO folder that is an alias of the
     * local folder name, the local folder must be created normally (alias logic
     * must not suppress a legitimately-new folder).
     */
    @Test
    fun `local_folder_with_no_cloud_alias_is_created_normally`() {
        // Cloud state: only /Documents — no Pictures/Bilder alias.
        val remoteChanges = mapOf(
            "/Documents" to cloudItem("/Documents", isFolder = true),
        )

        // Local: /Bilder (new folder not aliased to anything on cloud)
        mkLocalDir("/Bilder")
        mkLocalFile("/Bilder/holiday.jpg")

        val localChanges = mapOf(
            "/Bilder" to ChangeState.NEW,
            "/Bilder/holiday.jpg" to ChangeState.NEW,
        )

        val reconciler = paired()

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        // /Bilder must get a CreateRemoteFolder because no cloud alias exists.
        val mkdirs = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().map { it.path }
        assertTrue(
            mkdirs.any { it == "/Bilder" },
            "Local /Bilder (no cloud alias) must emit CreateRemoteFolder; got mkdirs=$mkdirs",
        )

        // The file under /Bilder must upload under /Bilder (no translation).
        val uploads = actions.filterIsInstance<SyncAction.Upload>().map { it.path }
        assertTrue(
            uploads.any { it == "/Bilder/holiday.jpg" },
            "Without cloud alias, /Bilder/holiday.jpg must upload as-is; got uploads=$uploads",
        )
    }

    // ── Additional edge-case tests ────────────────────────────────────────────

    /**
     * Edge case: non-XDG folder is not affected.  A folder named "Archive"
     * is not in any alias group and must be created normally.
     */
    @Test
    fun `non_xdg_folder_is_not_aliased`() {
        val remoteChanges = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
        )
        mkLocalDir("/Archive")
        mkLocalFile("/Archive/old.zip")

        val localChanges = mapOf(
            "/Archive" to ChangeState.NEW,
            "/Archive/old.zip" to ChangeState.NEW,
        )

        val reconciler = paired("Bilder" to "Pictures")

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        val mkdirs = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().map { it.path }
        assertTrue(
            mkdirs.any { it == "/Archive" },
            "Non-XDG /Archive folder must be created normally; got mkdirs=$mkdirs",
        )
    }

    // ── Test: nested alias name is NOT rewritten ──────────────────────────────

    /**
     * Invariant: alias translation is top-level only.  A path whose SECOND
     * component happens to match a known alias name (e.g. `/SomeDir/Bilder/photo.jpg`)
     * must NOT be rewritten — only `/Bilder/...` (top-level) is an alias.
     */
    @Test
    fun `nested_alias_name_is_not_rewritten`() {
        // Cloud state: /Pictures (canonical XDG folder) + /SomeDir (unrelated folder)
        val remoteChanges = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
            "/SomeDir" to cloudItem("/SomeDir", isFolder = true),
        )
        mkLocalDir("/SomeDir/Bilder")
        mkLocalFile("/SomeDir/Bilder/photo.jpg")

        val localChanges = mapOf(
            "/SomeDir" to ChangeState.UNCHANGED,
            "/SomeDir/Bilder" to ChangeState.NEW,
            "/SomeDir/Bilder/photo.jpg" to ChangeState.NEW,
        )

        val reconciler = paired("Bilder" to "Pictures")

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        // The nested /SomeDir/Bilder must be created as-is (not rewritten to /SomeDir/Pictures).
        val mkdirs = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().map { it.path }
        assertTrue(
            mkdirs.any { it == "/SomeDir/Bilder" },
            "Nested /SomeDir/Bilder must be created normally (not rewritten); got mkdirs=$mkdirs",
        )
        assertFalse(
            mkdirs.any { it == "/SomeDir/Pictures" },
            "Must NOT rewrite non-top-level Bilder to /SomeDir/Pictures; got mkdirs=$mkdirs",
        )

        // The file must upload under its original path (no translation).
        val uploads = actions.filterIsInstance<SyncAction.Upload>().map { it.path }
        assertTrue(
            uploads.any { it == "/SomeDir/Bilder/photo.jpg" },
            "Nested path must upload as-is; got uploads=$uploads",
        )
        assertFalse(
            uploads.any { it == "/SomeDir/Pictures/photo.jpg" },
            "Must NOT rewrite nested path to /SomeDir/Pictures/photo.jpg; got uploads=$uploads",
        )
    }

    // ── Test: file move within aliased folder collapses to server-side move ──

    /**
     * Invariant: a file renamed inside an aliased folder (e.g. `Bilder/a.jpg` →
     * `Bilder/b.jpg`) must be detected as a server-side move and NOT degrade to
     * a `DeleteRemote + Upload` re-upload pair.
     *
     * Transparent-adoption model (archive#115): the DB row is keyed by the REAL local
     * path (`/Bilder/a.jpg`) and carries the canonical remote path
     * (`/Pictures/a.jpg`) in `remotePath`. detectMoves runs on real-local paths,
     * so it pairs DeleteRemote(/Bilder/a.jpg) + Upload(/Bilder/b.jpg) into a
     * MoveRemote whose `path`/`fromPath` are real-local and whose `remoteTarget`
     * is the canonical destination. The canonical remote SOURCE is derived in the
     * executor from the source row's remotePath.
     *
     * Pre-fix: [detectMoves] probed `resolveLocal(canonicalPath)` =
     * syncRoot/Pictures/b.jpg which doesn't exist on disk (the real file is at
     * syncRoot/Bilder/b.jpg), so the upload was excluded from size-based move
     * detection.
     */
    @Test
    fun `file_move_within_aliased_folder_is_detected_as_server_side_move`() {
        val fileSize = 42

        // DB: the row is keyed by the REAL local path /Bilder/a.jpg and carries
        // the canonical remote path /Pictures/a.jpg in remotePath.
        db.upsertEntry(
            org.krost.unidrive.sync.model.SyncEntry(
                path = "/Bilder/a.jpg",
                remotePath = "/Pictures/a.jpg",
                remoteId = "id-pictures-a",
                remoteHash = "hash-a",
                remoteSize = fileSize.toLong(),
                remoteModified = java.time.Instant.parse("2026-01-01T00:00:00Z"),
                localMtime = 1000000L,
                localSize = fileSize.toLong(),
                isFolder = false,
                isPinned = false,
                isHydrated = true,
                lastSynced = java.time.Instant.parse("2026-01-01T00:00:00Z"),
            ),
        )

        // Local filesystem: Bilder/b.jpg exists (same size — the renamed file)
        mkLocalFile("/Bilder/b.jpg", size = fileSize)

        // localChanges: a.jpg deleted, b.jpg appeared — both under the alias name
        val localChanges = mapOf(
            "/Bilder/a.jpg" to ChangeState.DELETED,
            "/Bilder/b.jpg" to ChangeState.NEW,
        )

        // Remote: /Pictures folder exists (establishes canonical name for alias resolution).
        // No delta for /Pictures/a.jpg — the file is unchanged on the cloud side.
        val remoteChanges = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
        )

        val reconciler = paired("Bilder" to "Pictures") { _, item -> item.hash == "hash-a" }

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        val moves = actions.filterIsInstance<SyncAction.MoveRemote>()
        assertEquals(
            1, moves.size,
            "Expected one MoveRemote for alias-folder rename; got: $actions",
        )
        assertEquals("/Bilder/b.jpg", moves[0].path, "MoveRemote destination path stays real-local")
        assertEquals("/Bilder/a.jpg", moves[0].fromPath, "MoveRemote source path stays real-local")
        assertEquals(
            "/Pictures/b.jpg", moves[0].remoteTarget,
            "MoveRemote.remoteTarget must be the canonical destination",
        )

        // The Delete + Upload pair must have been collapsed — must NOT appear separately.
        assertFalse(
            actions.any { it is SyncAction.DeleteRemote && it.path == "/Bilder/a.jpg" },
            "DeleteRemote for /Bilder/a.jpg must be collapsed into MoveRemote; got: $actions",
        )
        assertFalse(
            actions.any { it is SyncAction.Upload && it.path == "/Bilder/b.jpg" },
            "Upload for /Bilder/b.jpg must be collapsed into MoveRemote; got: $actions",
        )
    }

    /**
     * Invariant: the streaming path must alias local Bilder/... to
     * Pictures/... regardless of how many pages separate the canonical
     * /Pictures folder entry from the child items being reconciled.
     *
     * Scenario (4 pages — defeats a 1-page lookahead):
     *   page 1 → /Bilder (local NEW) children: /Bilder/photo.jpg NEW
     *   page 2 → unrelated item (/Documents/file.txt)
     *   page 3 → another unrelated item (/Music/song.mp3)
     *   page 4 → /Pictures (canonical folder) — arrives LAST
     *
     * The pair is settled before the first page (#1835), so the alias fires from page 1 onward and NO /Bilder-prefixed
     * action is emitted across any of the 4 slices.
     *
     * Transparent-adoption model (archive#115): the alias FIRING is now observed via
     * `remoteTarget`/suppressed CreateRemoteFolder, not via a rewritten action
     * `path` (which always stays real-local /Bilder). When the alias does NOT
     * fire the alias folder is created on remote
     * (CreateRemoteFolder("/Bilder")) and the Upload carries NO remoteTarget;
     * when it DOES fire, no CreateRemoteFolder for /Bilder is emitted and the
     * Upload carries remoteTarget=/Pictures/photo.jpg.
     */
    @Test
    fun `streaming_reconcile_aliases_canonical_arriving_pages_later`() {
        // Local filesystem: /Bilder/photo.jpg (the aliased local file)
        mkLocalDir("/Bilder")
        mkLocalFile("/Bilder/photo.jpg", size = 77)

        val localChanges = mapOf(
            "/Bilder" to ChangeState.NEW,
            "/Bilder/photo.jpg" to ChangeState.NEW,
        )

        // page 1: children under the aliased folder — NO top-level canonical entry
        val page1Remote = mapOf(
            "/Pictures/photo.jpg" to cloudItem("/Pictures/photo.jpg", size = 77),
        )
        // pages 2–3: unrelated top-level items (no "Pictures" among them)
        val page2Remote = mapOf(
            "/Documents/file.txt" to cloudItem("/Documents/file.txt", size = 10),
        )
        val page3Remote = mapOf(
            "/Music/song.mp3" to cloudItem("/Music/song.mp3", size = 50),
        )
        // page 4: the canonical /Pictures folder arrives LAST
        val page4Remote = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
        )

        val reconciler = paired("Bilder" to "Pictures")

        val actionsPage1 = reconciler.resolveSlice(
            pageRemote = page1Remote,
            localChanges = localChanges,
        )
        val actionsPage2 = reconciler.resolveSlice(
            pageRemote = page2Remote,
            localChanges = localChanges,
        )
        val actionsPage3 = reconciler.resolveSlice(
            pageRemote = page3Remote,
            localChanges = localChanges,
        )
        val actionsPage4 = reconciler.resolveSlice(
            pageRemote = page4Remote,
            localChanges = localChanges,
        )

        val allActions = actionsPage1 + actionsPage2 + actionsPage3 + actionsPage4

        // (a) No CreateRemoteFolder for the adopted alias folder across any slice.
        val mkdirs = allActions.filterIsInstance<SyncAction.CreateRemoteFolder>()
        assertTrue(
            mkdirs.none { it.path == "/Bilder" || it.path.startsWith("/Bilder/") },
            "Must NOT emit CreateRemoteFolder for the adopted alias /Bilder; got mkdirs=${mkdirs.map { it.path }}",
        )

        // (b) /Bilder/photo.jpg keeps its real-local path and is reconciled with the remote /Pictures/photo.jpg that page 1
        // carries (the alias reverse-mapped it), as the buffered reconcile does. It is not planned as a local-only upload
        // by a page that does not carry it: the plan for the path equals the buffered plan, and no upload without the
        // canonical remoteTarget is planned.
        val fullRemote = page1Remote + page2Remote + page3Remote + page4Remote
        val buffered = reconciler.reconcile(fullRemote, localChanges)
        val finalized = reconciler.finalizeStreaming(allActions, fullRemote, localChanges)
        val atPhoto = { actions: List<SyncAction> -> actions.filter { it.path == "/Bilder/photo.jpg" } }
        assertTrue(atPhoto(buffered).isNotEmpty(), "the oracle plans the aliased file: $buffered")
        assertEquals(atPhoto(buffered), atPhoto(finalized), "the streamed plan for /Bilder/photo.jpg equals the buffered plan, action by action")
        assertTrue(
            finalized.filterIsInstance<SyncAction.Upload>().none { it.remoteTarget != "/Pictures/photo.jpg" },
            "an upload of the aliased file carries the canonical remoteTarget: $finalized",
        )
    }

    /**
     * Edge case: multiple XDG aliases in a single reconcile.  German locale:
     * Pictures→Bilder, Music→Musik — both already on cloud under English names.
     */
    @Test
    fun `multiple_xdg_aliases_resolved_in_one_reconcile`() {
        val remoteChanges = mapOf(
            "/Pictures" to cloudItem("/Pictures", isFolder = true),
            "/Music" to cloudItem("/Music", isFolder = true),
        )
        mkLocalDir("/Bilder")
        mkLocalDir("/Musik")
        mkLocalFile("/Bilder/photo.jpg")
        mkLocalFile("/Musik/song.mp3")

        val localChanges = mapOf(
            "/Bilder" to ChangeState.NEW,
            "/Musik" to ChangeState.NEW,
            "/Bilder/photo.jpg" to ChangeState.NEW,
            "/Musik/song.mp3" to ChangeState.NEW,
        )

        val reconciler = paired("Bilder" to "Pictures", "Musik" to "Music")

        val actions = reconciler.reconcile(remoteChanges, localChanges)

        val mkdirs = actions.filterIsInstance<SyncAction.CreateRemoteFolder>().map { it.path }
        assertFalse(mkdirs.any { it == "/Bilder" || it == "/Musik" || it.startsWith("/Bilder/") || it.startsWith("/Musik/") },
            "No CreateRemoteFolder for either adopted alias; got mkdirs=$mkdirs")

        // Uploads keep real-local paths; remoteTarget carries the canonical path.
        val uploads = actions.filterIsInstance<SyncAction.Upload>()
        val photo = uploads.find { it.path == "/Bilder/photo.jpg" }
        assertNotNull(photo, "photo.jpg upload must keep real-local /Bilder path; got=${uploads.map { it.path }}")
        assertEquals("/Pictures/photo.jpg", photo.remoteTarget, "photo.jpg remoteTarget must be canonical")
        val song = uploads.find { it.path == "/Musik/song.mp3" }
        assertNotNull(song, "song.mp3 upload must keep real-local /Musik path; got=${uploads.map { it.path }}")
        assertEquals("/Music/song.mp3", song.remoteTarget, "song.mp3 remoteTarget must be canonical")
    }
}

// ── The desktop's own names of the user folders; what is made of them: XdgFolderPairTest, XdgFolderWaitsTest ──

class XdgLocaleDirAliasesTest {
    @Test
    fun `parseUserDirsFile returns empty map for non-existent path`() {
        val result = parseUserDirsFile(java.nio.file.Paths.get("/nonexistent/user-dirs.dirs"))
        assertTrue(result.isEmpty())
    }

    @Test
    fun `parseUserDirsFile parses standard format`() {
        val content = """
            # This is a comment
            XDG_PICTURES_DIR="${'$'}HOME/Bilder"
            XDG_MUSIC_DIR="${'$'}HOME/Musik"
            XDG_DOWNLOAD_DIR="${'$'}HOME/Downloads"
        """.trimIndent()
        val tmpFile = TestScratch.file("user-dirs", ".dirs")
        try {
            java.nio.file.Files.writeString(tmpFile, content)
            val result = parseUserDirsFile(tmpFile)
            assertEquals("Bilder", result["XDG_PICTURES_DIR"])
            assertEquals("Musik", result["XDG_MUSIC_DIR"])
            assertEquals("Downloads", result["XDG_DOWNLOAD_DIR"])
        } finally {
            java.nio.file.Files.deleteIfExists(tmpFile)
        }
    }

    @Test
    fun `parseUserDirsFile handles nested path extracting basename only`() {
        // Some distros write full paths: XDG_PICTURES_DIR="$HOME/Photos/Camera"
        val content = """XDG_PICTURES_DIR="${'$'}HOME/Photos/Camera""""
        val tmpFile = TestScratch.file("user-dirs", ".dirs")
        try {
            java.nio.file.Files.writeString(tmpFile, content)
            val result = parseUserDirsFile(tmpFile)
            assertEquals("Camera", result["XDG_PICTURES_DIR"])
        } finally {
            java.nio.file.Files.deleteIfExists(tmpFile)
        }
    }
}
