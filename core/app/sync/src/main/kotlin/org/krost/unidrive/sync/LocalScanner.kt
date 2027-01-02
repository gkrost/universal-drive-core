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
    // Null means no verifiable hash; fall back to mtime+size only.
    private val hashAlgorithm: HashAlgorithm? = null,
    // Remote-style scope roots; empty = walk everything.
    private val scope: List<String> = emptyList(),
    private val ignored: ((path: String, isDir: Boolean) -> Boolean)? = null,
    // Returns true if an untracked item lies in a waiting folder and must be left untouched.
    private val waits: (path: String, row: SyncEntry?, isDir: Boolean) -> Boolean = { _, _, _ -> false },
    // Test seams.
    private val walkFileTree: (Path, FileVisitor<Path>) -> Unit = { start, visitor -> Files.walkFileTree(start, visitor) },
    private val newWriteBatch: (StateDatabase) -> ScanWriteBatch = { ScanWriteBatch(it) },
) {
    private val log = LoggerFactory.getLogger(LocalScanner::class.java)
    internal val parkedEntries = mutableSetOf<String>()
    private var owedFolders = emptySet<String>()
    private val scopeAncestors: Set<String> = SyncScope.ancestors(scope)

    private fun inScope(relativePath: String): Boolean = SyncScope.contains(relativePath, scope)

    private fun onScopePath(relativePath: String): Boolean = inScope(relativePath) || relativePath in scopeAncestors

    // Files where visitFileFailed swallowed an IOException; reset on each scan().
    var lastScanSkipped: Int = 0
        private set

    // Out-of-scope entries left unscanned (folders count as one); excludes excluded paths. Reset on each scan().
    var lastScopeSkipped: Int = 0
        private set

    private fun outOfScope(result: FileVisitResult): FileVisitResult {
        lastScopeSkipped++
        return result
    }

    // Siblings equal after NFC cannot coexist in the cloud; both are refused and never deleted. Rebuilt on each scan().
    private val blockedPaths = mutableSetOf<Path>()
    private val blockedKeys = mutableSetOf<String>()

    private fun underBlockedKey(path: String): Boolean = blockedKeys.any { path == it || path.startsWith("$it/") }

    // Unrepresentable names and folder symlinks refused during walk; skipped without planning deletes. Rebuilt on each scan().
    private val skippedKeys = mutableSetOf<String>()

    private fun underSkippedKey(path: String): Boolean = skippedKeys.any { path == it || path.startsWith("$it/") }

    fun isUnderSkippedEntry(path: String): Boolean = underSkippedKey(path)

    val skippedEntryKeys: Set<String> get() = skippedKeys.toSet()

    /** True when nothing may be planned for [path] (NFC clash or skipped entry). */
    fun isUnderRefusedLocalEntry(path: String): Boolean = underBlockedKey(path) || underSkippedKey(path)

    fun isUnderNfcCollision(path: String): Boolean = underBlockedKey(path)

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
        isParkedPath(relativePath).also { if (it) parkedEntries += relativePath } || excludePatterns.any { pattern -> Reconciler.matchesGlob(relativePath, pattern) } ||
            ignored?.invoke(relativePath, isDir) == true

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
     * Walks the sync root and reports differences from state.db.
     * Pass [detectDeletions] = false for upload-only rescans so rows are looked up per visited file instead of loading all rows.
     */
    fun scan(
        detectDeletions: Boolean = true,
        onProgress: ((Int) -> Unit)? = null,
    ): Map<String, ChangeState> {
        val changes = mutableMapOf<String, ChangeState>()
        blockedPaths.clear()
        blockedKeys.clear()
        skippedKeys.clear().also { lastScopeSkipped = 0; parkedEntries.clear(); owedFolders = db.owedFolders() }
        val seenPaths = mutableSetOf<String>()
        var skipped = 0
        // Paths the walk could not read; the root itself is "".
        val unreadable = mutableSetOf<String>()

        fun underUnreadable(path: String): Boolean = unreadable.any { path == it || path.startsWith("$it/") }

        val dbEntries = if (detectDeletions) db.rowsForScan() else null

        fun knownEntry(path: String): SyncEntry? = if (dbEntries != null) dbEntries[path] else db.getEntry(path)

        var visited = 0
        val heartbeat = onProgress?.let { cb -> ScanHeartbeat(cb) }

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
                    // Canonicalize to NFC to match remote/state.db keys.
                    val relativePath = PathNormalizer.nfc(engineKey(syncRoot.relativize(file)))
                    if (isExcluded(relativePath)) return FileVisitResult.CONTINUE
                    if (!inScope(relativePath)) return outOfScope(FileVisitResult.CONTINUE)
                    localNameIssue(relativePath)?.let { reason ->
                        skipped++
                        skippedKeys.add(relativePath)
                        LogPath.warn(log, "Skipping local file {}: {}", LogPath.hashed(relativePath), LogPath.atDebug(reason))
                        return FileVisitResult.CONTINUE
                    }
                    // Skip symlinks to folders; file symlinks are still uploaded as files.
                    if (attrs.isSymbolicLink && Files.isDirectory(file)) {
                        skipped++
                        skippedKeys.add(relativePath)
                        unreadable.add(relativePath)
                        LogPath.warn(log, "Skipping linked folder {}: it is a symbolic link to a folder", LogPath.hashed(relativePath))
                        return FileVisitResult.CONTINUE
                    }
                    // Read link target attrs so we match what upload sees; broken/retargeted links must not become deletes.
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
                    if (waits(relativePath, entry, false) || isOwedOtherKind(entry, isDirectoryOnDisk = false, owedFolders)) return FileVisitResult.CONTINUE
                    if (entry != null && entry.isFolder) {
                        // Leave the folder row intact so the plan deletes it by remote id before uploading this file.
                        changes[relativePath] = ChangeState.NEW
                    } else if (entry == null) {
                        changes[relativePath] = ChangeState.NEW
                        // Pending-upload row (remoteId=null, always hydrated) so status shows localSize and failed first uploads retry.
                        if (!writes.upsertIfCurrent(relativePath, null) { pendingUploadRow(relativePath, fileAttrs) }) {
                            changes.remove(relativePath)
                        }
                    } else if (entry.isHydrated) {
                        val currentMtime = fileAttrs.lastModifiedTime().toMillis()
                        val currentSize = fileAttrs.size()
                        if (currentMtime != entry.localMtime || currentSize != entry.localSize) {
                            // Hash-compare only when size is unchanged to skip re-upload on touch-only changes.
                            val isTouchOnly =
                                currentMtime != entry.localMtime &&
                                    currentSize == entry.localSize &&
                                    hashAlgorithm != null &&
                                    !entry.remoteHash.isNullOrEmpty()
                            // Fall back to recorded local SHA-256 when provider exposes no comparable remote hash.
                            val isLocalHashTouchOnly =
                                !isTouchOnly &&
                                    currentMtime != entry.localMtime &&
                                    currentSize == entry.localSize &&
                                    entry.localHash != null
                            if (isTouchOnly) {
                                writes.release() // Don't hold DB write lock while hashing.
                                val localHash =
                                    try {
                                        HashVerifier.computeHash(file, hashAlgorithm)
                                    } catch (e: IOException) {
                                        log.debug("#1056: cannot hash {} to check a touch-only change: {}", file, e.message)
                                        null
                                    }
                                if (localHash == entry.remoteHash) {
                                    writes.upsertIfCurrent(relativePath, entry) { it!!.copy(localMtime = currentMtime) }
                                } else {
                                    changes[relativePath] = ChangeState.MODIFIED
                                }
                            } else if (isLocalHashTouchOnly) {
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
                        !writes.isRecordedOrStub(file, fileAttrs, entry) &&
                        holdsUserBytes(file, fileAttrs, entry)
                    ) {
                        // User wrote into a placeholder stub; report edit so recovery download does not overwrite it.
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
                    val relativePath = PathNormalizer.nfc(engineKey(syncRoot.relativize(dir)))
                    if (isExcluded(relativePath, isDir = true)) return FileVisitResult.SKIP_SUBTREE
                    if (!onScopePath(relativePath)) return outOfScope(FileVisitResult.SKIP_SUBTREE)
                    // Junctions/mounted volumes lead outside sync root; mark unreadable so nothing under them counts as deleted.
                    if (LinkedEntries.leadsElsewhere(dir, attrs)) {
                        skipped++
                        skippedKeys.add(relativePath.removeSuffix("/"))
                        unreadable.add(relativePath.removeSuffix("/"))
                        LogPath.warn(log, "Skipping linked folder {}: it leads outside the sync root", LogPath.hashed(relativePath))
                        return FileVisitResult.SKIP_SUBTREE
                    }
                    if (isOwedOtherKind(knownEntry(relativePath), isDirectoryOnDisk = true, owedFolders)) return FileVisitResult.SKIP_SUBTREE.also { unreadable.add(relativePath) }
                    refuseNfcTwins(dir)
                    seenPaths.add(relativePath)

                    if (knownEntry(relativePath).let { it?.isFolder != true && !waits(relativePath, it, true) }) {
                        changes[relativePath] = ChangeState.NEW
                    }
                    return FileVisitResult.CONTINUE
                }

                // Log and continue rather than aborting the walk; mark unreadable so rows under it are not deleted.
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
            // Roll back any open transaction so autoCommit does not stay false for later beginBatch calls.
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

// For a row that waits for its content: a file that is still the one it was last synced with is unedited, a download replaces it.
internal fun holdsUserBytes(
    file: Path,
    attrs: BasicFileAttributes,
    entry: SyncEntry,
): Boolean {
    if (looksLikePlaceholder(file, entry, shorterIsPartialDownload = false)) return false
    return entry.localSize == null || entry.localSize == 0L || differsFromBaseline(attrs, entry)
}

internal fun differsFromBaseline(
    attrs: BasicFileAttributes,
    entry: SyncEntry,
): Boolean = attrs.size() != entry.localSize || attrs.lastModifiedTime().toMillis() != entry.localMtime
