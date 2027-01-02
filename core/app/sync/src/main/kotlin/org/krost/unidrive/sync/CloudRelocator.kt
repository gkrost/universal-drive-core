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

    /** Emitted after each file; [doneFiles]/[doneSize] include skipped files. */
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

/** Thrown when the relocate target root is not a folder and could not be created. */
class TargetRootException(
    message: String,
    cause: Throwable? = null,
) : Exception(message, cause)

class CloudRelocator(
    private val source: CloudProvider,
    private val target: CloudProvider,
    private val skipExisting: Boolean = true,
    private val maxConcurrentTransfers: Int = 4,
) {
    private val log = LoggerFactory.getLogger(CloudRelocator::class.java)

    /** Active temp directory exposed for shutdown-hook cleanup on SIGINT/abort. */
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

    /** Returns `(path, size)` for source files exceeding `target.maxFileSizeBytes()`; empty if no cap. */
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

    internal enum class Equivalence(
        val isSkip: Boolean,
    ) {
        HASH(true),
        SIZE_ONLY(true),
        CONFLICT(false),
        DIFFERENT(false),
    }

    // Comparable hashes decide; unequal hashes with same known algorithm and size mean CONFLICT.
    // Otherwise fall back to size-only (e.g. WebDAV without ETag, cross-provider hash mismatch).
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

    // Ensures targetPath and missing ancestors are folders; throws TargetRootException before any transfer if not.
    private suspend fun ensureTargetRoot(targetPath: String) {
        val segments = targetPath.split('/').filter { it.isNotEmpty() }
        if (segments.isEmpty()) return
        val rootEntry = targetEntry(targetPath)
        if (rootEntry == TargetEntry.FOLDER) return
        var parentCreated = false
        for (depth in 1..segments.size) {
            val prefix = "/" + segments.take(depth).joinToString("/")
            val forRoot = if (depth < segments.size) " (for --target-path $targetPath)" else ""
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

    // Typed not-found means empty folder; any other failure propagates.
    private suspend fun targetChildren(path: String): List<CloudItem> =
        try {
            target.listChildren(path)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (org.krost.unidrive.engine.RemoteErrors.isNotFound(e)) emptyList() else throw e
        }

    // When target listing failed (index == null), still walk subfolders but skip files.
    private fun walkable(
        items: List<CloudItem>,
        index: Map<String, CloudItem>?,
    ): List<CloudItem> = if (index != null) items else items.filter { it.isFolder }

    // Forgive a failed create only if a follow-up lookup confirms the folder exists (e.g. duplicate 409).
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

    // Reports one error for an uncreatable target folder and skips its subtree instead of failing every child.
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
        // channelFlow lets concurrent transfer coroutines call send() safely.
        channelFlow {
            val startTime = System.currentTimeMillis()
            val (totalSize, totalFiles) =
                if (knownTotalSize != null && knownTotalFiles != null) {
                    knownTotalSize to knownTotalFiles
                } else {
                    preFlightCheck(sourcePath)
                }
            send(MigrateEvent.Started(totalFiles = totalFiles, totalSize = totalSize))

            // emitMutex keeps (doneFiles, doneSize) snapshots consistent across concurrent sends.
            val migratedFiles = AtomicInteger(0)
            val migratedSize = AtomicLong(0L)
            val skippedFiles = AtomicInteger(0)
            val skippedSize = AtomicLong(0L)
            val errorCount = AtomicInteger(0)
            val emitMutex = Mutex()
            val transferSemaphore = Semaphore(maxConcurrentTransfers)
            val tempDir = Files.createTempDirectory(FrozenNames.RELOCATE_TEMP_DIR_PREFIX)
            currentTempDir = tempDir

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

            // Null when listing failed (non-404): walk skips this folder's files rather than overwriting blind.
            suspend fun targetIndex(path: String): Map<String, CloudItem>? {
                if (!skipExisting) return emptyMap()
                return try {
                    targetChildren(path).associateBy { it.name }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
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

            // Extension on CoroutineScope so launch binds to coroutineScope (joined before Completed), not ProducerScope.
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

                        // Capture outer scope so a child CancellationException can cancel siblings explicitly.
                        val outerScope: kotlinx.coroutines.CoroutineScope = this
                        launchWithPermit(transferSemaphore) {
                            // Opaque UUID scratch path so concurrent /a/x and /b/x transfers never collide.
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
    // No flowOn(Dispatchers.IO): inner launches must share the channelFlow dispatcher; callers offload IO.

    companion object {
        private val gcLog = LoggerFactory.getLogger(CloudRelocator::class.java)

        /** Deletes orphaned `unidrive-relocate-*` temp dirs older than [maxAgeMs] from crashes/SIGKILL. Never throws. */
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

// Acquire permit before launching so the walk back-pressures instead of spawning one coroutine per file.
private suspend fun CoroutineScope.launchWithPermit(
    semaphore: Semaphore,
    block: suspend CoroutineScope.() -> Unit,
) {
    semaphore.acquire()
    launch(block = block).invokeOnCompletion { semaphore.release() }
}
