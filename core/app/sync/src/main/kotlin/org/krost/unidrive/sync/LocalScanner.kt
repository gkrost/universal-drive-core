package org.krost.unidrive.sync

import org.krost.unidrive.engine.localNameIssue
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.ScanHeartbeat
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.sync.model.ChangeState
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.io.LinkedEntries
import org.krost.unidrive.io.engineKey
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.FileVisitResult
import java.nio.file.FileVisitor
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import java.time.Instant

class LocalScanner(
    private val syncRoot: Path,
    private val db: StateDatabase,
    private val excludePatterns: List<String> = emptyList(),
    // archive#112: algorithm used to compute remoteHash strings for this provider.
    // Null means "no verifiable hash" — fall back to mtime+size only.
    private val hashAlgorithm: HashAlgorithm? = null,
    // Remote-style scope roots; empty = walk everything. Only in-scope subtrees and
    // the folders leading to them are walked, so local content outside the scope is
    // neither scanned nor given a pending-upload row.
    private val scope: List<String> = emptyList(),
    // archive#660: the ignore rules (null = none), asked beside the exclude patterns: an ignored path is not reported, an
    // ignored folder is not walked.
    private val ignored: ((path: String, isDir: Boolean) -> Boolean)? = null,
    // Test seam: the walk. A test makes a folder fail to open, which a temp folder on Windows cannot be made to do;
    // production never sets it.
    private val walkFileTree: (Path, FileVisitor<Path>) -> Unit = { start, visitor -> Files.walkFileTree(start, visitor) },
    // Test seam (gkrost/unidrive-cli#744): how the scan's writes are grouped into transactions.
    private val newWriteBatch: (StateDatabase) -> ScanWriteBatch = { ScanWriteBatch(it) },
) {
    private val log = LoggerFactory.getLogger(LocalScanner::class.java)
    private val scopeAncestors: Set<String> = SyncScope.ancestors(scope)

    private fun inScope(relativePath: String): Boolean = SyncScope.contains(relativePath, scope)

    private fun onScopePath(relativePath: String): Boolean = inScope(relativePath) || relativePath in scopeAncestors

    // UD-736: count of files where visitFileFailed swallowed an IOException so
    // the walk could continue. Reset at the start of each scan(). Caller can
    // read this after scan() returns to surface a "skipped N entries" notice.
    var lastScanSkipped: Int = 0
        private set

    // gkrost/unidrive-cli#1030: top-level local entries a scoped walk left out: each out-of-scope file met in a folder
    // on the way to the scope, and each out-of-scope folder as ONE entry (its subtree is never walked, so never counted).
    // Excluded paths are not counted. Reset by every scan().
    var lastScopeSkipped: Int = 0
        private set

    private fun outOfScope(result: FileVisitResult): FileVisitResult {
        lastScopeSkipped++
        return result
    }

    // archive#503/#491: local siblings whose names are equal after NFC but differ in code points
    // cannot both live under one cloud name. Both are refused (owner decision, archive#491). Rebuilt
    // by every scan(): the clash exists for as long as the twins do.
    //  - blockedPaths: absolute on-disk paths of the refused members (files skipped,
    //    folders pruned with their whole subtree).
    //  - blockedKeys: their shared NFC remote-style paths. Never reported as changes and
    //    never DELETED: a state row for the key is left exactly as it is (nothing is deleted
    //    remotely or locally; a previously synced member just stops being uploaded).
    private val blockedPaths = mutableSetOf<Path>()
    private val blockedKeys = mutableSetOf<String>()

    private fun underBlockedKey(path: String): Boolean = blockedKeys.any { path == it || path.startsWith("$it/") }

    // gkrost/unidrive-cli#582/#583: local entries the walk met and refused, so that they are "not seen" without being
    // "gone": a name the file system cannot carry (a lone UTF-16 surrogate has no UTF-8 form, a trailing dot on Windows)
    // and a symbolic link to a folder. Owner decision: skipped with one warning, never uploaded or mirrored, left as
    // they are, and nothing is planned for them in either direction, a delete least of all. Rebuilt by every scan().
    private val skippedKeys = mutableSetOf<String>()

    private fun underSkippedKey(path: String): Boolean = skippedKeys.any { path == it || path.startsWith("$it/") }

    /** True when [path] is, or lies below, a local entry the last [scan] met and refused (a bad name, a linked folder). */
    fun isUnderSkippedEntry(path: String): Boolean = underSkippedKey(path)

    /** The paths the last [scan] met and refused for their name or for being a link to a folder. */
    val skippedEntryKeys: Set<String> get() = skippedKeys.toSet()

    /** True when nothing may be planned for [path]: an NFC clash member (archive#503) or a skipped entry (#582, #583). */
    fun isUnderRefusedLocalEntry(path: String): Boolean = underBlockedKey(path) || underSkippedKey(path)

    /** archive#503: whether [path] (an NFC path) is, or lies below, a name the last [scan] refused as an NFC clash. */
    fun isUnderNfcCollision(path: String): Boolean = underBlockedKey(path)

    /** archive#503: the NFC paths the last [scan] refused (empty when there is no clash). */
    val nfcCollisionKeys: Set<String> get() = blockedKeys.toSet()

    private fun refuseNfcTwins(dir: Path) {
        val byKey = LinkedHashMap<String, MutableList<Path>>()
        try {
            Files.newDirectoryStream(dir).use { ds ->
                for (child in ds) {
                    // Ordinal NFC comparison only; no case folding (sigma / final sigma are distinct).
                    byKey.getOrPut(PathNormalizer.nfc(child.fileName.toString())) { mutableListOf() }.add(child)
                }
            }
        } catch (e: IOException) {
            log.debug("#503: cannot list {} to check for NFC twins: {}", dir, e.message)
            return
        }
        for ((nfcName, members) in byKey) {
            if (members.map { it.fileName.toString() }.distinct().size < 2) continue
            val nfcPath = PathNormalizer.nfc(engineKey(syncRoot.relativize(dir.resolve(nfcName))))
            if (isExcluded(nfcPath, Files.isDirectory(members[0])) || !onScopePath(nfcPath)) continue
            blockedPaths.addAll(members)
            blockedKeys.add(nfcPath)
            val names = members.map { it.fileName.toString() }.sorted()
            LogPath.warn(
                log, "Local path collision at {}: {} are the same name for the cloud (Unicode normalisation, #491); " +
                    "neither is synced - rename one",
                LogPath.hashed(nfcPath),
                LogPath.hashedList(names),
            )
        }
    }

    // Real bytes in the place of a placeholder that the row was not synced with. archive#1043: a row that waits for newer
    // cloud content still describes its file; a file that matches that baseline is unedited, the download replaces it.
    private fun holdsUserBytes(
        file: Path,
        attrs: BasicFileAttributes,
        entry: SyncEntry,
    ): Boolean {
        if (looksLikePlaceholder(file, entry, shorterIsPartialDownload = false)) return false
        val size = entry.localSize ?: return true
        return size == 0L || attrs.size() != size || attrs.lastModifiedTime().toMillis() != entry.localMtime
    }

    // Files.exists is false also when the answer is "permission denied" or an I/O error. Only a path that is provably
    // not there is deleted; when the file system cannot tell, the row is left as it is.
    private fun provablyMissing(
        relativePath: String,
        localPath: Path,
    ): Boolean =
        try {
            Files.readAttributes(localPath, BasicFileAttributes::class.java)
            false
        } catch (_: NoSuchFileException) {
            true
        } catch (e: IOException) {
            // Linux answers a path through a file with "not a directory", which has no exception type of its own.
            val root = syncRoot.toAbsolutePath().normalize()
            val underFile =
                generateSequence(localPath.parent) { it.parent }
                    .takeWhile { it != root && it.startsWith(root) }
                    .any { Files.isRegularFile(it) }
            if (!underFile) {
                LogPath.warn(
                    log, "Cannot tell whether {} still exists ({}: {}); its row is kept",
                    LogPath.hashed(relativePath),
                    e.javaClass.simpleName,
                    LogPath.atDebug(e.message),
                )
            }
            underFile
        }

    private fun isExcluded(
        relativePath: String,
        isDir: Boolean = false,
    ): Boolean =
        excludePatterns.any { pattern -> Reconciler.matchesGlob(relativePath, pattern) } ||
            ignored?.invoke(relativePath, isDir) == true

    private fun hasRecordedStats(
        attrs: BasicFileAttributes,
        entry: SyncEntry,
    ): Boolean = attrs.size() == entry.localSize && attrs.lastModifiedTime().toMillis() == entry.localMtime

    // The size of the zeros an older `free` left under the stats of the file they replaced. A row without stats gets none (#742).
    private fun mayBeUnrecordedStub(
        attrs: BasicFileAttributes,
        entry: SyncEntry,
    ): Boolean {
        val size = attrs.size()
        if (size == 0L || entry.localMtime == null || entry.localSize == null || hasRecordedStats(attrs, entry)) return false
        return size == entry.localSize || size == entry.remoteSize
    }

    private fun pendingUploadRow(
        relativePath: String,
        fileAttrs: BasicFileAttributes,
    ) = SyncEntry(
        path = relativePath,
        remoteId = null,
        remoteHash = null,
        remoteSize = 0,
        remoteModified = null,
        localMtime = fileAttrs.lastModifiedTime().toMillis(),
        localSize = fileAttrs.size(),
        isFolder = false,
        isPinned = false,
        isHydrated = true,
        lastSynced = Instant.EPOCH,
    )

    /**
     * Walks the sync root and reports what differs from state.db.
     *
     * With [detectDeletions] (a full sync) every alive row the walk did not see is also checked against
     * the file system and reported as DELETED, which loads all rows once and costs one exclude-pattern
     * run and a file-system call per row. The daemon's rescan (archive#504, archive#552) only uploads and never acts on
     * a deletion, so it passes `false`: rows are then looked up by path for the files the walk visits,
     * and the cost follows the files on disk instead of the rows in state.db.
     */
    fun scan(
        detectDeletions: Boolean = true,
        onProgress: ((Int) -> Unit)? = null,
    ): Map<String, ChangeState> {
        val changes = mutableMapOf<String, ChangeState>()
        blockedPaths.clear()
        blockedKeys.clear()
        skippedKeys.clear().also { lastScopeSkipped = 0 }
        val seenPaths = mutableSetOf<String>()
        var skipped = 0
        // What the walk could not read, and so did not see; the root itself is "".
        val unreadable = mutableSetOf<String>()

        fun underUnreadable(path: String): Boolean = unreadable.any { path == it || path.startsWith("$it/") }

        // Load all DB entries once — avoids N+1 queries during file tree walk. Without deletion detection the
        // walk asks for the few rows it needs instead (archive#552).
        val dbEntries = if (detectDeletions) db.rowsForScan() else null

        fun knownEntry(path: String): SyncEntry? = if (dbEntries != null) dbEntries[path] else db.getEntry(path)

        // UD-742 / UD-352: heartbeat — fire onProgress every 5000 items OR
        // every 10s wall-clock since the last fire, whichever comes first.
        // Math lives in the shared ScanHeartbeat helper so the local + remote
        // scan paths stay in lockstep.
        var visited = 0
        val heartbeat = onProgress?.let { cb -> ScanHeartbeat(cb) }

        // UD-240h / gkrost/unidrive-cli#744: the walk's writes (a UD-901 pending-upload row per NEW file) share short
        // transactions, not one commit each (67k single-row INSERTs on a first sync) and not one for the whole walk (which
        // kept the write lock from other processes for minutes). See ScanWriteBatch. A walk that throws rolls back only the
        // open transaction; rows of earlier commits stay, and the recovery loops (Reconciler UD-901, the daemon's replay of
        // pendingUploadPaths) upload a pending row whose file the next scan finds unchanged.
        val writes = newWriteBatch(db)
        var batchCommitted = false
        try {

        if (Files.isDirectory(syncRoot)) refuseNfcTwins(syncRoot)
        if (Files.isDirectory(syncRoot)) walkFileTree(
            syncRoot,
            object : SimpleFileVisitor<Path>() {
                override fun visitFile(
                    file: Path,
                    attrs: BasicFileAttributes,
                ): FileVisitResult {
                    writes.releaseIfExpired()
                    if (file in blockedPaths) return FileVisitResult.CONTINUE
                    // archive#171: canonicalize to NFC so an NFD on-disk name matches the
                    // NFC remote/state.db key in the reconciler.
                    val relativePath = PathNormalizer.nfc(engineKey(syncRoot.relativize(file)))
                    if (isExcluded(relativePath)) return FileVisitResult.CONTINUE
                    if (!inScope(relativePath)) return outOfScope(FileVisitResult.CONTINUE)
                    // A tree can arrive via WSL or an extended Win32 path. Do not
                    // persist a pending upload Windows cannot resolve later (archive#526).
                    localNameIssue(relativePath)?.let { reason ->
                        skipped++
                        skippedKeys.add(relativePath)
                        LogPath.warn(log, "Skipping local file {}: {}", LogPath.hashed(relativePath), LogPath.atDebug(reason))
                        return FileVisitResult.CONTINUE
                    }
                    // gkrost/unidrive-cli#583: the walk does not follow links, so a symbolic link to a folder reaches
                    // visitFile as a "file". It is no file: uploaded as one it fails on every sync, mirrored as a folder
                    // it would be followed. Skipped like a junction. (A link to a file is still uploaded as a file.)
                    if (attrs.isSymbolicLink && Files.isDirectory(file)) {
                        skipped++
                        skippedKeys.add(relativePath)
                        unreadable.add(relativePath)
                        LogPath.warn(log, "Skipping linked folder {}: it is a symbolic link to a folder", LogPath.hashed(relativePath))
                        return FileVisitResult.CONTINUE
                    }
                    // The walk supplies the link's own attributes, while upload opens its target. Compare and record
                    // the same file revision upload sees; a broken or retargeted link must not become a deletion.
                    val fileAttrs =
                        if (attrs.isSymbolicLink) {
                            try {
                                Files.readAttributes(file, BasicFileAttributes::class.java)
                            } catch (e: IOException) {
                                skipped++
                                unreadable.add(relativePath)
                                LogPath.warn(log, "Skipping unreadable file link {} ({}: {})", LogPath.hashed(relativePath), e.javaClass.simpleName, LogPath.atDebug(e.message))
                                return FileVisitResult.CONTINUE
                            }
                        } else {
                            attrs
                        }
                    if (attrs.isSymbolicLink && !fileAttrs.isRegularFile) {
                        skipped++
                        unreadable.add(relativePath)
                        LogPath.warn(log, "Skipping file link {}: its target is not a regular file", LogPath.hashed(relativePath))
                        return FileVisitResult.CONTINUE
                    }
                    seenPaths.add(relativePath)
                    visited++

                    val entry = knownEntry(relativePath)
                    if (entry != null && entry.isFolder) {
                        // gkrost/unidrive-cli#723: a file where the tracked row is a folder. The row is left as it is:
                        // the plan deletes the folder through its remote id and then uploads this file as a new item,
                        // which a pending-upload row written over it would make impossible.
                        changes[relativePath] = ChangeState.NEW
                    } else if (entry == null) {
                        changes[relativePath] = ChangeState.NEW
                        // UD-901: write a pending-upload row immediately so the file's
                        // localSize is visible to `status` before the upload completes.
                        // remoteId=null marks "not yet uploaded"; applyUpload() later
                        // upserts the same path, promoting the row to a fully-synced
                        // state once the byte transfer succeeds.
                        //
                        // archive#739: the row is hydrated whatever the bytes are. A path with no
                        // row cannot be an engine placeholder: the engine's placeholders
                        // are 0-byte files (UD-222), and a freed or interrupted one keeps
                        // its row. The UD-209b sparse probe used to run here and recorded a
                        // real all-zero file (a preallocated database, a disk image) as not
                        // hydrated, so it was not a pending upload and a failed first upload
                        // was never retried. Stubs with a row are still probed where the row
                        // is acted on (looksLikePlaceholder, PlaceholderManager.isSparse),
                        // and a same-size remote file is still compared by applyCreatePlaceholder.
                        // The row was read before the walk (or before a hash): another process may have written the path
                        // since. The write is decided on the row as it is inside the chunk (ScanWriteBatch.upsertIfCurrent);
                        // when it changed, the path is left to the next scan rather than reported against a stale view.
                        if (!writes.upsertIfCurrent(relativePath, null) { pendingUploadRow(relativePath, fileAttrs) }) {
                            changes.remove(relativePath)
                        }
                    } else if (entry.isHydrated) {
                        val currentMtime = fileAttrs.lastModifiedTime().toMillis()
                        val currentSize = fileAttrs.size()
                        if (currentMtime != entry.localMtime || currentSize != entry.localSize) {
                            // archive#112: mtime changed but size is the same — potential touch-only.
                            // Hash-compare to avoid a needless re-upload when content is identical.
                            // Only gate on size-unchanged to skip large-file hashing on real edits.
                            val isTouchOnly =
                                currentMtime != entry.localMtime &&
                                    currentSize == entry.localSize &&
                                    hashAlgorithm != null &&
                                    !entry.remoteHash.isNullOrEmpty()
                            // archive#396: no comparable remote hash (Internxt: hashAlgorithm() is null) —
                            // fall back to the SHA-256 the engine recorded when it wrote or sent
                            // these bytes. Rows without one behave exactly as before.
                            val isLocalHashTouchOnly =
                                !isTouchOnly &&
                                    currentMtime != entry.localMtime &&
                                    currentSize == entry.localSize &&
                                    entry.localHash != null
                            if (isTouchOnly) {
                                // archive#1056: a file held open by another process (a sharing violation on Windows)
                                // can't be hashed: treat it as changed, as the archive#396 branch below does, rather
                                // than abort the walk and, with it, every scan that meets the file.
                                writes.release() // hashing is slow: not with the write lock held
                                val localHash =
                                    try {
                                        HashVerifier.computeHash(file, hashAlgorithm)
                                    } catch (e: IOException) {
                                        log.debug("#1056: cannot hash {} to check a touch-only change: {}", file, e.message)
                                        null
                                    }
                                if (localHash == entry.remoteHash) {
                                    // Content unchanged — refresh tracked mtime so this file
                                    // isn't re-hashed on every subsequent scan.
                                    writes.upsertIfCurrent(relativePath, entry) { it!!.copy(localMtime = currentMtime) }
                                } else {
                                    changes[relativePath] = ChangeState.MODIFIED
                                }
                            } else if (isLocalHashTouchOnly) {
                                // An unreadable file (locked by another process) can't be verified:
                                // treat it as changed, as before, rather than abort the walk.
                                writes.release()
                                val unchanged =
                                    try {
                                        HashVerifier.computeSha256Hex(file) == entry.localHash
                                    } catch (e: IOException) {
                                        log.debug("#396: cannot hash {} to check a touch-only change: {}", file, e.message)
                                        false
                                    }
                                if (unchanged) {
                                    log.debug(
                                        "#396: {} mtime {} -> {} with identical content; treating as touch-only",
                                        relativePath,
                                        entry.localMtime,
                                        currentMtime,
                                    )
                                    writes.upsertIfCurrent(relativePath, entry) { it!!.copy(localMtime = currentMtime) }
                                } else {
                                    changes[relativePath] = ChangeState.MODIFIED
                                }
                            } else {
                                changes[relativePath] = ChangeState.MODIFIED
                            }
                        }
                    } else if (entry.remoteId != null &&
                        !entry.isFolder &&
                        mayBeUnrecordedStub(fileAttrs, entry) &&
                        isAllZero(file.also { writes.release() }) // a read of the whole stub: not with the write lock held
                    ) {
                        // #1801: recorded once, so that later scans judge it by its stats and do not read it again.
                        writes.upsertIfCurrent(relativePath, entry) {
                            it!!.copy(localMtime = fileAttrs.lastModifiedTime().toMillis(), localSize = fileAttrs.size())
                        }
                    } else if (entry.remoteId != null &&
                        !entry.isFolder &&
                        !hasRecordedStats(fileAttrs, entry) &&
                        holdsUserBytes(file, fileAttrs, entry)
                    ) {
                        // Not hydrated, yet the file holds real bytes: the user saved into the
                        // placeholder stub. Report the edit so the recovery download cannot replace
                        // it. A stub (zero bytes, or zeros of the remote size) is skipped: its mtime
                        // is synthetic and the recovery download is what fills it.
                        changes[relativePath] = ChangeState.MODIFIED
                    }

                    heartbeat?.tick(visited)
                    return FileVisitResult.CONTINUE
                }

                override fun preVisitDirectory(
                    dir: Path,
                    attrs: BasicFileAttributes,
                ): FileVisitResult {
                    if (dir == syncRoot) return FileVisitResult.CONTINUE
                    if (dir in blockedPaths) return FileVisitResult.SKIP_SUBTREE
                    // archive#171: canonicalize to NFC (see visitFile).
                    val relativePath = PathNormalizer.nfc(engineKey(syncRoot.relativize(dir)))
                    if (isExcluded(relativePath, isDir = true)) return FileVisitResult.SKIP_SUBTREE
                    if (!onScopePath(relativePath)) return outOfScope(FileVisitResult.SKIP_SUBTREE)
                    // A junction or a mounted volume leads out of the sync root: its content is not walked and not
                    // uploaded. Like an unreadable folder, nothing at or under it counts as deleted.
                    if (LinkedEntries.leadsElsewhere(dir, attrs)) {
                        skipped++
                        skippedKeys.add(relativePath.removeSuffix("/"))
                        unreadable.add(relativePath.removeSuffix("/"))
                        LogPath.warn(log, "Skipping linked folder {}: it leads outside the sync root", LogPath.hashed(relativePath))
                        return FileVisitResult.SKIP_SUBTREE
                    }
                    refuseNfcTwins(dir)
                    seenPaths.add(relativePath)

                    // gkrost/unidrive-cli#723: a folder where the tracked row is a file is a new item too; the file's row
                    // stays for the plan's delete.
                    if (knownEntry(relativePath)?.isFolder != true) {
                        changes[relativePath] = ChangeState.NEW
                    }
                    return FileVisitResult.CONTINUE
                }

                // UD-736: SimpleFileVisitor's default re-throws and aborts the
                // entire walk. That's catastrophic when one Cloud-Files-API
                // placeholder fails to recall (foreign client offline — UD-900),
                // a permission-denied entry shows up, or an in-flight rename
                // races us. Log and continue so the rest of the tree is still
                // visited. The entry is not seen, and neither is anything in a
                // folder that could not be opened: rows at or under it are not
                // reported as deleted.
                override fun visitFileFailed(
                    file: Path,
                    exc: IOException,
                ): FileVisitResult {
                    skipped++
                    val relativePath = PathNormalizer.nfc(engineKey(syncRoot.relativize(file)))
                    unreadable.add(relativePath.removeSuffix("/"))
                    LogPath.warn(
                        log, "Skipping unreadable file {} ({}: {})",
                        LogPath.hashed(relativePath),
                        exc.javaClass.simpleName,
                        LogPath.atDebug(exc.message),
                    )
                    return FileVisitResult.CONTINUE
                }
            },
        )

        lastScanSkipped = skipped

        if (dbEntries != null) {
            for (entry in dbEntries.values) {
                if (entry.path !in seenPaths) {
                    if (isExcluded(entry.path, entry.isFolder)) continue
                    if (!onScopePath(entry.path)) continue
                    if (underBlockedKey(entry.path)) continue
                    if (underUnreadable(entry.path)) continue
                    // archive#526: a name the filesystem cannot resolve (a trailing space, creatable through
                    // an extended-length path or a Linux tool) threw here and aborted the whole scan.
                    // Skip it with the walk's own warning shape and leave the row exactly as it is.
                    if (localNameIssue(entry.path) != null) {
                        LogPath.warn(log, "Skipping local file {}: the name cannot be represented on this filesystem", LogPath.hashed(entry.path))
                        continue
                    }
                    val localPath = safeResolveLocal(syncRoot, entry.path)
                    if (provablyMissing(entry.path, localPath)) {
                        changes[entry.path] = ChangeState.DELETED
                    }
                }
            }
        }

        writes.release()
        batchCommitted = true
        return changes
        } finally {
            // UD-240h: roll back the open transaction if the walk threw past the last release. Without this,
            // autoCommit stays false and the engine's later beginBatch silently piggybacks on our open tx.
            if (!batchCommitted) {
                try {
                    writes.rollback()
                } catch (e: Exception) {
                    log.warn("UD-240h: rollbackBatch failed in scan() finally", e)
                }
            }
        }
    }
}
