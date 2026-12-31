package org.krost.unidrive.sync

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.io.LogPath
import org.slf4j.LoggerFactory
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

sealed class MigrateEvent {
    abstract val doneFiles: Int
    abstract val doneSize: Long
    abstract val totalFiles: Int
    abstract val totalSize: Long

    data class Started(
        override val doneFiles: Int = 0,
        override val doneSize: Long = 0L,
        override val totalFiles: Int,
        override val totalSize: Long,
    ) : MigrateEvent()

    /**
     * Emitted after each file is processed — transferred or skipped.
     * [doneFiles] and [doneSize] include both transferred and skipped.
     * [skippedFiles] and [skippedSize] are the subset that were skipped
     * because the target already had an equivalent file.
     */
    data class FileProgressEvent(
        override val doneFiles: Int,
        override val doneSize: Long,
        override val totalFiles: Int,
        override val totalSize: Long,
        val skippedFiles: Int = 0,
        val skippedSize: Long = 0L,
    ) : MigrateEvent()

    data class Completed(
        override val doneFiles: Int,
        override val doneSize: Long,
        override val totalFiles: Int = doneFiles,
        override val totalSize: Long = doneSize,
        val errorCount: Int,
        val durationMs: Long,
        val skippedFiles: Int = 0,
        val skippedSize: Long = 0L,
    ) : MigrateEvent()

    data class Error(
        val message: String,
    ) : MigrateEvent() {
        override val doneFiles: Int = 0
        override val doneSize: Long = 0L
        override val totalFiles: Int = 0
        override val totalSize: Long = 0L
    }
}

/** gkrost/unidrive-cli#826: the relocate target root is not a folder and could not be made one. */
class TargetRootException(
    message: String,
    cause: Throwable? = null,
) : Exception(message, cause)

class CloudRelocator(
    private val source: CloudProvider,
    private val target: CloudProvider,
    private val skipExisting: Boolean = true,
    /**
     * UD-289: maximum number of files transferred in parallel during the
     * walk. Pre-fix the walk processed one file at a time end-to-end —
     * a single slow upload (e.g. mid-stream connection-reset that triggered
     * UD-288's 5-attempt retry budget at ~22 min/attempt) blocked every
     * subsequent file behind it. Default 4 mirrors the SyncEngine Pass 2
     * cap (UD-263); per-target tuning happens via the same provider
     * metadata (`maxConcurrentTransfers`).
     */
    private val maxConcurrentTransfers: Int = 4,
) {
    private val log = LoggerFactory.getLogger(CloudRelocator::class.java)

    /**
     * UD-269: exposes the temp directory currently in use by [migrate] so the
     * RelocateCommand shutdown hook can clean it up on SIGINT / kill -9. The
     * normal-completion path of [migrate] already deletes it via the existing
     * `finally` block; this property only matters for the abort path.
     *
     * @Volatile because it's read by the JVM shutdown hook (a different
     * thread) while the migrate flow is running on Dispatchers.IO.
     */
    @Volatile
    var currentTempDir: java.nio.file.Path? = null
        private set

    suspend fun preFlightCheck(
        sourcePath: String,
        onProgress: ((fileCount: Int, currentPath: String) -> Unit)? = null,
    ): Pair<Long, Int> {
        var totalSize = 0L
        var fileCount = 0

        suspend fun walk(path: String) {
            val items = source.listChildren(path)
            for (item in items) {
                if (item.isFolder) {
                    walk(item.path)
                } else {
                    totalSize += item.size
                    fileCount++
                    onProgress?.invoke(fileCount, item.path)
                }
            }
        }

        walk(sourcePath)
        return totalSize to fileCount
    }

    /**
     * UD-327: scan the source tree for files that exceed the target's
     * per-file size cap. Synology DSM WebDAV defaults to 4 GiB unless the
     * admin reconfigured `/etc/nginx/app.d/server.webdav.conf`; without
     * this pre-flight, oversized PUTs fail at minute 10 of a wasted
     * transfer with a 409 / silent connection reset.
     *
     * Returns the list of (path, size) tuples for files exceeding the
     * cap, in walk order. Empty list when:
     *  - target.maxFileSizeBytes() returns null (provider has no cap, or
     *    user didn't configure one) — the check is a no-op.
     *  - all source files fit within the cap.
     *
     * Caller (RelocateCommand) is responsible for surfacing the list to
     * the user and deciding whether to proceed (warn-only / strict abort
     * via flag — left to the caller).
     */
    suspend fun preflightOversized(sourcePath: String): List<Pair<String, Long>> {
        val cap = target.maxFileSizeBytes() ?: return emptyList()
        val oversized = mutableListOf<Pair<String, Long>>()

        suspend fun walk(path: String) {
            for (item in source.listChildren(path)) {
                if (item.isFolder) {
                    walk(item.path)
                } else if (item.size > cap) {
                    oversized.add(item.path to item.size)
                }
            }
        }
        walk(sourcePath)
        return oversized
    }

    /** How a source file relates to the file already at its target path (gkrost/unidrive-cli#62). */
    internal enum class Equivalence(
        /** True when the target file may be taken for the source file, so the transfer is skipped. */
        val isSkip: Boolean,
    ) {
        /** Both sides report a hash and the hashes agree: proven the same content. */
        HASH(true),

        /** No comparable hash exists and the sizes agree: assumed the same, not proven. */
        SIZE_ONLY(true),

        /**
         * Both providers report a hash of the same algorithm, the sizes agree and the hashes differ: two different files
         * under one name. Neither may be taken for the other, and nothing may overwrite or delete either.
         */
        CONFLICT(false),

        /** The sizes differ (and no hash proves otherwise): the target is stale or partial and is transferred again. */
        DIFFERENT(false),
    }

    /**
     * Compares a source file with the candidate target file at its path.
     *
     * Two hashes are comparable when both exist and the providers do not report different algorithms (a provider that
     * reports none is taken to carry the same format as the other side, as equal strings are then the only evidence).
     * Comparable hashes decide: equal is [Equivalence.HASH]; unequal is a [Equivalence.CONFLICT] when the sizes agree
     * and both providers named the same algorithm, so the mismatch is certain. Only when no hash is comparable does
     * size alone decide ([Equivalence.SIZE_ONLY]): Synology WebDAV has no ETag, and cross-provider hashes rarely share
     * an algorithm. A size-only match is a weaker claim and the caller must say so.
     */
    internal fun compare(
        src: CloudItem,
        dst: CloudItem,
    ): Equivalence {
        val srcAlgorithm = source.hashAlgorithm()
        val dstAlgorithm = target.hashAlgorithm()
        val algorithmsDiffer = srcAlgorithm != null && dstAlgorithm != null && srcAlgorithm != dstAlgorithm
        val sameKnownAlgorithm = srcAlgorithm != null && srcAlgorithm == dstAlgorithm
        if (src.hash != null && dst.hash != null && !algorithmsDiffer) {
            if (src.hash == dst.hash) return Equivalence.HASH
            if (sameKnownAlgorithm && src.size == dst.size) return Equivalence.CONFLICT
        }
        return if (src.size == dst.size) Equivalence.SIZE_ONLY else Equivalence.DIFFERENT
    }

    /** True when the target file may be taken for the source file: proven by hash or, failing a hash, by size. */
    internal fun isEquivalent(
        src: CloudItem,
        dst: CloudItem,
    ): Boolean = compare(src, dst).isSkip

    private fun conflictMessage(
        newTarget: String,
        src: CloudItem,
        dst: CloudItem,
    ): String {
        LogPath.warn(
            log, "Conflict at {}: source and target hold different content (hash {} vs {}, size {}); " +
                "nothing was transferred and neither copy was changed",
            LogPath.hashed(newTarget),
            src.hash,
            dst.hash,
            src.size,
        )
        return "Conflict at $newTarget: the target already holds a different file of the same size " +
            "(hash ${src.hash} on the source, ${dst.hash} on the target); " +
            "nothing was transferred and neither copy was changed"
    }

    private fun logSizeOnlySkip(
        newTarget: String,
        src: CloudItem,
    ) {
        LogPath.warn(
            log, "Skipping {}: matched by size only ({} bytes), no comparable hash to prove the content is equal; " +
                "its source copy will not be deleted by --delete-source",
            LogPath.hashed(newTarget),
            src.size,
        )
    }

    /** What the target holds at a path: a folder, a file, or nothing the lookup could show (absent, or the lookup failed). */
    private enum class TargetEntry { FOLDER, FILE, UNKNOWN }

    private suspend fun targetEntry(path: String): TargetEntry =
        try {
            if (target.getMetadata(path).isFolder) TargetEntry.FOLDER else TargetEntry.FILE
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.debug("getMetadata for target '{}' failed: {}: {}", path, e.javaClass.simpleName, e.message)
            TargetEntry.UNKNOWN
        }

    /**
     * gkrost/unidrive-cli#826: makes sure the target root [targetPath] is a folder, creating it and its missing
     * ancestors top-down, or throws [TargetRootException] when it cannot.
     *
     * An existing root costs one lookup and nothing else. A folder is created only after a lookup did not show it;
     * a create that fails is accepted when a second lookup then shows the folder (a 409 for a folder that is there:
     * OneDrive answers it for a true duplicate). Anything else — Internxt's 409 whose only twin is trashed (#767),
     * a refused name, an outage — stops the run before any transfer, under its own name.
     */
    private suspend fun ensureTargetRoot(targetPath: String) {
        val segments = targetPath.split('/').filter { it.isNotEmpty() }
        if (segments.isEmpty()) return
        val rootEntry = targetEntry(targetPath)
        if (rootEntry == TargetEntry.FOLDER) return
        var parentCreated = false
        for (depth in 1..segments.size) {
            val prefix = "/" + segments.take(depth).joinToString("/")
            val forRoot = if (depth < segments.size) " (for --target-path $targetPath)" else ""
            // Below a folder this run created there is nothing to look up; the root itself was looked up above.
            val entry =
                when {
                    parentCreated -> TargetEntry.UNKNOWN
                    depth == segments.size -> rootEntry
                    else -> targetEntry(prefix)
                }
            if (entry == TargetEntry.FOLDER) continue
            if (entry == TargetEntry.FILE) {
                throw TargetRootException("Target path $prefix is a file, not a folder$forRoot; nothing was transferred")
            }
            val failure = createTargetFolder(prefix)
            if (failure != null) {
                throw TargetRootException(
                    "Could not create the target folder $prefix$forRoot: " +
                        "${failure.javaClass.simpleName}: ${failure.message}; nothing was transferred",
                    failure,
                )
            }
            parentCreated = true
        }
    }

    // #743 finding 8: a target folder the provider answers with a typed not-found holds nothing; any other failure
    // propagates to the caller.
    private suspend fun targetChildren(path: String): List<CloudItem> =
        try {
            target.listChildren(path)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) emptyList() else throw e
        }

    // #743 finding 8: a folder whose target listing failed ([index] null) has its subfolders walked, not its files.
    private fun walkable(
        items: List<CloudItem>,
        index: Map<String, CloudItem>?,
    ): List<CloudItem> = if (index != null) items else items.filter { it.isFolder }

    /**
     * Creates [path] on the target; null when it is a folder afterwards, else the create's failure. A failed create is
     * forgiven only when a lookup then shows the folder (it was there: the create answered a 409).
     */
    private suspend fun createTargetFolder(path: String): Exception? =
        try {
            target.createFolder(path)
            LogPath.info(log, "Created target folder {}", LogPath.hashed(path))
            null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (targetEntry(path) == TargetEntry.FOLDER) null else e
        }

    /**
     * gkrost/unidrive-cli#767: true when the target folder is there to walk into. A failed create is forgiven only when
     * the folder is there afterwards. Otherwise (Internxt's 409 whose only twin is trashed, a refused name) the folder
     * is one error under its own name, counted and handed to [report], and its subtree is not walked, instead of one
     * "parent gone (trashed?)" error per file below it.
     */
    private suspend fun targetFolderReady(
        sourceFolder: String,
        targetFolder: String,
        errorCount: AtomicInteger,
        report: suspend (MigrateEvent.Error) -> Unit,
    ): Boolean {
        val failure = createTargetFolder(targetFolder) ?: return true
        LogPath.warn(log, "Could not create target folder {}: {}: {}", LogPath.hashed(targetFolder), failure.javaClass.simpleName, LogPath.atDebug(failure.message))
        errorCount.incrementAndGet()
        report(
            MigrateEvent.Error(
                "Could not create the target folder $targetFolder: ${failure.javaClass.simpleName}: " +
                    "${failure.message}; nothing below $sourceFolder was transferred",
            ),
        )
        return false
    }

    fun migrate(
        sourcePath: String,
        targetPath: String,
        knownTotalSize: Long? = null,
        knownTotalFiles: Int? = null,
        manifest: MigrationManifest? = null,
    ): Flow<MigrateEvent> =
        // UD-289: channelFlow (vs flow) lets concurrent file-transfer
        // coroutines call send() safely. Pre-fix the walk processed
        // one file at a time end-to-end — a single slow upload blocked
        // every subsequent file behind it (a 22-minute connection-reset
        // retry on one file delayed all 4000 others on the WebDAV-DSM
        // run that motivated this ticket).
        channelFlow {
            val startTime = System.currentTimeMillis()
            val (totalSize, totalFiles) =
                if (knownTotalSize != null && knownTotalFiles != null) {
                    knownTotalSize to knownTotalFiles
                } else {
                    preFlightCheck(sourcePath)
                }
            send(MigrateEvent.Started(totalFiles = totalFiles, totalSize = totalSize))

            // UD-289: counters are atomic so launched coroutines don't
            // race when reading running totals for FileProgressEvent.
            // emitMutex serialises the FileProgressEvent + Error sends
            // so the (doneFiles, doneSize) tuple stays internally
            // consistent — without it a reader could see e.g.
            // doneFiles=5 with doneSize from when only 3 had completed.
            val migratedFiles = AtomicInteger(0)
            val migratedSize = AtomicLong(0L)
            val skippedFiles = AtomicInteger(0)
            val skippedSize = AtomicLong(0L)
            val errorCount = AtomicInteger(0)
            val emitMutex = Mutex()
            val transferSemaphore = Semaphore(maxConcurrentTransfers)
            val tempDir = Files.createTempDirectory(FrozenNames.RELOCATE_TEMP_DIR_PREFIX)
            currentTempDir = tempDir // UD-269: published for shutdown-hook cleanup.

            suspend fun emitProgress() {
                emitMutex.withLock {
                    send(
                        MigrateEvent.FileProgressEvent(
                            doneFiles = migratedFiles.get() + skippedFiles.get(),
                            doneSize = migratedSize.get() + skippedSize.get(),
                            totalFiles = totalFiles,
                            totalSize = totalSize,
                            skippedFiles = skippedFiles.get(),
                            skippedSize = skippedSize.get(),
                        ),
                    )
                }
            }

            // #743 finding 8: null when the target folder could not be listed. Only a typed not-found is an empty
            // folder; any other failure (a 503, a timeout) is one error under the folder's name, and the walk skips
            // the folder's files instead of uploading them over a target it could not check.
            suspend fun targetIndex(path: String): Map<String, CloudItem>? {
                if (!skipExisting) return emptyMap()
                return try {
                    targetChildren(path).associateBy { it.name }
                } catch (e: CancellationException) {
                    // UD-286: never absorb cancellation — re-throw before the
                    // generic catch so structured concurrency keeps working.
                    throw e
                } catch (e: Exception) {
                    // UD-286: log class name + throwable so postmortem can
                    // distinguish IOException / WSAECONNABORTED / 503 / 404 / …
                    LogPath.warn(
                        log, "targetIndex failed for '{}', its files are not transferred: {}: {}",
                        LogPath.hashed(path),
                        e.javaClass.simpleName,
                        LogPath.atDebug(e.message),
                        LogPath.atDebug(e),
                    )
                    errorCount.incrementAndGet()
                    val message =
                        "Could not list the target folder $path: ${e.javaClass.simpleName}: ${e.message}; " +
                            "the files in it were not transferred"
                    emitMutex.withLock { send(MigrateEvent.Error(message)) }
                    null
                }
            }

            // UD-289: walk is defined as an extension on CoroutineScope so
            // `launch { ... }` inside resolves to the SCOPE PASSED IN by the
            // outer `coroutineScope { walk(...) }` block, not the channelFlow's
            // ProducerScope. Without this distinction, launches escape the
            // join boundary — Completed gets sent before per-file work runs.
            suspend fun kotlinx.coroutines.CoroutineScope.walk(
                sourcePrefix: String,
                targetPrefix: String,
            ) {
                val items = source.listChildren(sourcePrefix)
                val existingByName = targetIndex(targetPrefix)
                log.debug(
                    "target-index for {}: {} entries, keys={}",
                    targetPrefix,
                    existingByName?.size,
                    existingByName?.keys?.take(5),
                )
                for (item in walkable(items, existingByName)) {
                    val itemName = item.name
                    val newSource = if (sourcePrefix == "/") "/$itemName" else "$sourcePrefix/$itemName"
                    val newTarget = if (targetPrefix == "/") "/$itemName" else "$targetPrefix/$itemName"

                    if (item.isFolder) {
                        manifest?.recordVisitedFolder(item.path, item.id)
                        if (targetFolderReady(newSource, newTarget, errorCount) { emitMutex.withLock { send(it) } }) {
                            walk(newSource, newTarget)
                        }
                    } else {
                        val existing = existingByName?.get(itemName)
                        val equivalence = if (existing != null && !existing.isFolder) compare(item, existing) else null
                        if (existing != null) {
                            log.debug(
                                "skip-check {}: isFolder={} equivalence={}",
                                itemName,
                                existing.isFolder,
                                equivalence,
                            )
                        }
                        if (existing != null && equivalence == Equivalence.CONFLICT) {
                            // gkrost/unidrive-cli#62: two different files under one name. Neither transferred over the
                            // target nor recorded in the manifest (so the source delete refuses); reported as an error.
                            errorCount.incrementAndGet()
                            val message = conflictMessage(newTarget, item, existing)
                            emitMutex.withLock { send(MigrateEvent.Error(message)) }
                            continue
                        }
                        if (existing != null && equivalence?.isSkip == true) {
                            if (equivalence == Equivalence.SIZE_ONLY) logSizeOnlySkip(newTarget, item)
                            manifest?.recordSkippedEquivalent(
                                item.path,
                                item.id,
                                newTarget,
                                hashEquivalent = equivalence == Equivalence.HASH,
                            )
                            skippedFiles.incrementAndGet()
                            skippedSize.addAndGet(item.size)
                            emitProgress()
                            continue
                        }

                        // UD-289: capture the outer coroutineScope so a per-file
                        // CancellationException can cancel siblings explicitly
                        // (Kotlin's structured concurrency does NOT auto-propagate
                        // a child CE up to the scope — the scope just sees the
                        // child as "cancelled" and continues. UD-286 relies on
                        // CE escaping the migrate flow so the caller's `assertFailsWith
                        // <CancellationException>` triggers; without explicit
                        // outerScope.cancel(e), the scope completes normally and
                        // siblings finish in parallel).
                        val outerScope: kotlinx.coroutines.CoroutineScope = this
                        // #743 finding 9: the slot is taken before the coroutine exists, so the walk waits while every
                        // slot is busy instead of parking one coroutine per file of the tree.
                        launchWithPermit(transferSemaphore) {
                            // gkrost/unidrive-cli#63: one opaque scratch path per transfer (not pre-created, as before). Naming it by the leaf
                            // would make /a/x and /b/x share a path while they run side by side.
                            val tempFile = tempDir.resolve("transfer-${java.util.UUID.randomUUID()}.part")
                            try {
                                val size =
                                    withContext(Dispatchers.IO) {
                                        source.download(newSource, tempFile)
                                    }
                                val uploaded = target.upload(tempFile, newTarget)
                                manifest?.recordTransferred(item.path, item.id, newTarget, uploaded.id)
                                migratedFiles.incrementAndGet()
                                migratedSize.addAndGet(size)
                                emitProgress()
                            } catch (e: CancellationException) {
                                // UD-286 + UD-289: cancel siblings + re-throw
                                // so the channelFlow body's outer try/catch
                                // sees CE and lets it escape via .toList().
                                outerScope.cancel(e)
                                throw e
                            } catch (e: Exception) {
                                LogPath.warn(
                                    log, "Failed to migrate {}: {}: {}",
                                    LogPath.hashed(newSource),
                                    e.javaClass.simpleName,
                                    LogPath.atDebug(e.message),
                                    LogPath.atDebug(e),
                                )
                                errorCount.incrementAndGet()
                                emitMutex.withLock {
                                    send(
                                        MigrateEvent.Error(
                                            "Failed to migrate $newSource: ${e.javaClass.simpleName}: ${e.message}",
                                        ),
                                    )
                                }
                            } finally {
                                Files.deleteIfExists(tempFile)
                            }
                        }
                    }
                }
            }

            try {
                try {
                    // gkrost/unidrive-cli#826: the walk creates the source's subfolders, not the target root, so a missing
                    // root failed every file as "parent gone (trashed?)". A root that cannot be made fails the run in the
                    // catch below, once and under its own name, before any file moves.
                    ensureTargetRoot(targetPath)
                    coroutineScope { walk(sourcePath, targetPath) }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LogPath.warn(
                        log, "Migration walk failed at {}: {}: {}",
                        LogPath.hashed(sourcePath),
                        e.javaClass.simpleName,
                        LogPath.atDebug(e.message),
                        LogPath.atDebug(e),
                    )
                    // gkrost/unidrive-cli#61: the walk itself failed, so the run is not clean — mark it
                    // failed the same way a per-file failure is. Without this a mid-walk loss reported
                    // errorCount == 0 and the delete pass could not tell.
                    errorCount.incrementAndGet()
                    emitMutex.withLock {
                        send(
                            MigrateEvent.Error(
                                "Migration failed: ${e.javaClass.simpleName}: ${e.message}",
                            ),
                        )
                    }
                }
            } finally {
                runCatching { tempDir.toFile().deleteRecursively() }
                currentTempDir = null
            }
            val duration = System.currentTimeMillis() - startTime
            send(
                MigrateEvent.Completed(
                    doneFiles = migratedFiles.get() + skippedFiles.get(),
                    doneSize = migratedSize.get() + skippedSize.get(),
                    totalFiles = totalFiles,
                    totalSize = totalSize,
                    errorCount = errorCount.get(),
                    durationMs = duration,
                    skippedFiles = skippedFiles.get(),
                    skippedSize = skippedSize.get(),
                ),
            )
        }
    // UD-289: NO flowOn(Dispatchers.IO) here — channelFlow manages its
    // own context, and the inner launches (which need to run before
    // coroutineScope returns) need to share the dispatcher with the
    // channelFlow body. flowOn(Dispatchers.IO) added a hop that
    // de-coordinated the launches with the channelFlow's join. Production
    // callers (RelocateCommand) wrap the collect in
    // `withContext(Dispatchers.IO)` already (see UD-294 + UD-263), so
    // the IO offload happens at a higher layer.

    companion object {
        private val gcLog = LoggerFactory.getLogger(CloudRelocator::class.java)

        /**
         * UD-269: scan the JVM's `java.io.tmpdir` for `unidrive-relocate-*`
         * directories older than [maxAgeMs] and delete them recursively.
         *
         * Catches the case where a previous relocate aborted via kill -9 / OS
         * force-terminate / power loss — neither the in-flow `finally` nor the
         * RelocateCommand shutdown hook ran, so the temp directory survives.
         * Without this GC the user accumulates a `unidrive-relocate-<random>/`
         * orphan per crashed run.
         *
         * Default age is 24 h: long enough that a legitimate concurrent
         * relocate (rare but possible) doesn't get its tempDir deleted out
         * from under it; short enough that disk reclaim happens within a day.
         *
         * Returns the number of directories actually deleted (0 = no orphans).
         * Logs WARN per directory it can't delete; never throws.
         */
        fun cleanStaleTempDirs(
            tmpDir: java.nio.file.Path =
                java.nio.file.Paths
                    .get(System.getProperty("java.io.tmpdir")),
            maxAgeMs: Long = 24L * 60 * 60 * 1000,
        ): Int {
            val now = System.currentTimeMillis()
            var deleted = 0
            runCatching {
                Files.list(tmpDir).use { stream ->
                    stream
                        .filter {
                            it.fileName.toString().startsWith(FrozenNames.RELOCATE_TEMP_DIR_PREFIX) && Files.isDirectory(it)
                        }.forEach { dir ->
                            val age =
                                runCatching {
                                    now - Files.getLastModifiedTime(dir).toMillis()
                                }.getOrNull() ?: return@forEach
                            if (age >= maxAgeMs) {
                                if (runCatching { dir.toFile().deleteRecursively() }.getOrElse { false }) {
                                    deleted++
                                } else {
                                    LogPath.warn(gcLog, "UD-269: failed to delete stale relocate tempdir: {}", LogPath.hashed(dir))
                                }
                            }
                        }
                }
            }
            return deleted
        }
    }
}

// #743 finding 9: takes a permit of [semaphore], suspending while none is free, and only then launches [block], which
// gives the permit back however it ends (also when the coroutine is cancelled before it starts).
private suspend fun CoroutineScope.launchWithPermit(
    semaphore: Semaphore,
    block: suspend CoroutineScope.() -> Unit,
) {
    semaphore.acquire()
    launch(block = block).invokeOnCompletion { semaphore.release() }
}
