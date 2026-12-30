package org.krost.unidrive.cli

import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.krost.unidrive.http.Priority
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import org.krost.unidrive.AuthenticationException
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.FrozenNames
import org.krost.unidrive.io.stagingSiblingName
import org.krost.unidrive.sync.ConflictLog
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.PLACED_BY_HYDRATE
import org.krost.unidrive.sync.PlaceholderManager
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.UnvouchedBytes
import org.krost.unidrive.sync.judgeUnvouchedBytes
import org.krost.unidrive.sync.keepAsideAsConflictCopy
import org.krost.unidrive.sync.recordHydrationPlacement
import picocli.CommandLine
import picocli.CommandLine.Command
import picocli.CommandLine.Model.CommandSpec
import picocli.CommandLine.Option
import picocli.CommandLine.Parameters
import picocli.CommandLine.ParentCommand
import picocli.CommandLine.Spec
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

@Command(name = "get", description = ["Download file content (hydrate)"], mixinStandardHelpOptions = true)
class GetCommand : Callable<Int> {
    @ParentCommand
    lateinit var parent: Main

    @Parameters(index = "0", description = ["Remote path to download"])
    lateinit var path: String

    @Spec
    lateinit var spec: CommandSpec

    @Option(names = ["--concurrency", "-c"], description = ["Number of parallel downloads (default: 4)"])
    var concurrency: Int = 4

    @Option(names = ["--delay-ms"], description = ["Delay between download starts in milliseconds (default: 0)"])
    var delayMs: Long = 0L

    override fun call(): Int {
        if (concurrency <= 0) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--concurrency must be > 0 (got $concurrency)",
            )
        }
        if (delayMs < 0) {
            throw CommandLine.ParameterException(
                spec.commandLine(),
                "--delay-ms must be >= 0 (got $delayMs)",
            )
        }
        parent.mountRouteOrMirror("get") { mountGet(it, path, concurrency, delayMs) }?.let { return it }
        val lock = parent.acquireProfileLock()
        val provider = parent.createProvider()
        val config = parent.loadSyncConfig()
        val profile = parent.resolveCurrentProfile()
        val db = StateDatabase(parent.providerConfigDir().resolve("state.db"))
        db.initialize()
        // The daemon's own guard, so get leaves alone what the profile excludes.
        val guard =
            cliExclusionGuard(config, profile.name, profile.mode, db = db, lost = { path -> db.getEntry(path)?.let { !it.isFolder && it.isPendingUpload } == true }) { path ->
                db.getEntry(path)?.let { !it.isFolder && it.remoteId != null } == true
            }
        var exitCode = 0
        val normalizedPath = if (path.startsWith("/")) path else "/$path"
        val entry = db.getEntry(normalizedPath)
        val placeholder = PlaceholderManager(config.syncRoot)
        val keepAside = keepAsideOneAtATime(placeholder, db, daemonConflictLog(profile.name, parent.providerConfigDir()))

        try {
            if (refusesForOpenMove("get", db, normalizedPath)) return 1
            runBlocking(Priority.Foreground) {
                val isFolder =
                    entry?.isFolder ?: java.nio.file.Files
                        .isDirectory(placeholder.resolveLocal(normalizedPath))
                if (guard.isExcludedPath(normalizedPath, isFolder)) {
                    System.err.println("get: skipped excluded item: $normalizedPath")
                    // A path named on the command line that is not downloaded is not a success.
                    exitCode = EXCLUDED_EXIT
                    return@runBlocking
                }
                provider.authenticateOrSignIn()

                if (isFolder) {
                    val prefix = if (normalizedPath.endsWith("/")) normalizedPath else "$normalizedPath/"
                    val candidates = db.getEntriesByPrefix(prefix).filterNot { it.isFolder }
                    val excludedCount = candidates.count { guard.isExcludedPath(it.path, false) }
                    val (blocked, wanted) = refuseOccupied(candidates, placeholder) { guard.isExcludedPath(it, false) }
                    exitCode = minOf(blocked, SKIPPED_EXIT)
                    val children =
                        wanted.filter { child ->
                            if (!child.isHydrated) return@filter true
                            placeholder.isSparse(placeholder.resolveLocal(child.path), child.remoteSize)
                        }
                    if (children.isEmpty()) {
                        if (excludedCount > 0) {
                            println("Skipped $excludedCount excluded file(s) under $normalizedPath")
                        } else if (blocked == 0) {
                            println("Already hydrated: $normalizedPath")
                        }
                        return@runBlocking
                    }
                    println("Hydrating ${children.size} file(s) under $normalizedPath...")
                    val totalBytes = AtomicLong(0)
                    val okCount =
                        java.util.concurrent.atomic
                            .AtomicInteger(0)
                    val skipCount =
                        java.util.concurrent.atomic
                            .AtomicInteger(0)
                    val keptCount = AtomicInteger(0)
                    val semaphore = Semaphore(concurrency)
                    kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
                        val dbMutex = Mutex()
                        for (child in children) {
                            if (delayMs > 0) delay(delayMs)
                            launch {
                                semaphore.withPermit {
                                    val localPath = placeholder.resolveLocal(child.path)
                                    val bytes =
                                        try {
                                            fetchKeepingEdits(provider, child.path, localPath, child, keepAside)
                                                ?: run { keptCount.incrementAndGet(); exitCode = SKIPPED_EXIT; return@withPermit }
                                        } catch (e: Exception) {
                                            println("  ${child.path}... skipped (${e.message})")
                                            skipCount.incrementAndGet()
                                            return@withPermit
                                        }
                                    placeholder.restoreMtime(child.path, child.remoteModified)
                                    db.recordHydrationPlacement(child.path, PLACED_BY_HYDRATE) // gkrost/universal-drive-core#1250: the download placed the content
                                    dbMutex.withLock {
                                        db.upsertEntry(
                                            child.copy(
                                                isHydrated = true,
                                                localMtime =
                                                    java.nio.file.Files
                                                        .getLastModifiedTime(localPath)
                                                        .toMillis(),
                                                localSize =
                                                    java.nio.file.Files
                                                        .size(localPath),
                                                lastSynced = Instant.now(),
                                            ),
                                        )
                                    }
                                    totalBytes.addAndGet(bytes)
                                    okCount.incrementAndGet()
                                    val sizeLabel =
                                        if (child.remoteSize > 0) {
                                            "[${CliProgressReporter.formatSize(
                                                bytes,
                                            )} / ${CliProgressReporter.formatSize(child.remoteSize)}]"
                                        } else {
                                            CliProgressReporter.formatSize(bytes)
                                        }
                                    println("  ${child.path}... $sizeLabel")
                                }
                            }
                        }
                    }
                    val ok = okCount.get()
                    val skip = skipCount.get()
                    val total = children.size
                    val kept = if (keptCount.get() > 0) "${keptCount.get()} kept: local changes that were never synced, " else ""
                    println(
                        "Downloaded ${CliProgressReporter.formatSize(totalBytes.get())} total  " +
                            "($ok/$total ok, $skip skipped, $kept$excludedCount excluded)",
                    )
                    if (skip > 0) {
                        println("Tip: re-run the same command to retry skipped files.")
                        // A download that did not happen is not a success for a script.
                        exitCode = SKIPPED_EXIT
                    }
                } else {
                    exitCode = getFile(provider, db, placeholder, normalizedPath, entry, keepAside)
                }
            }
        } catch (e: AuthenticationException) {
            parent.handleAuthError(e, provider)
        } finally {
            db.close()
            lock.unlock()
        }
        return exitCode
    }

    // One file on a mirror profile; answers the exit code.
    private suspend fun getFile(
        provider: CloudProvider,
        db: StateDatabase,
        placeholder: PlaceholderManager,
        normalizedPath: String,
        entry: org.krost.unidrive.sync.model.SyncEntry?,
        keepAside: KeepAside,
    ): Int {
        val localPath = placeholder.resolveLocal(normalizedPath)
        if (occupiedByNonFile(localPath)) return refuseNonFile(normalizedPath)
        if (entry?.isHydrated == true && placeholder.holdsFullCopy(localPath, entry.remoteSize)) {
            println("Already hydrated: $normalizedPath")
            return 0
        }

        val unlisted = if (entry == null) provider.getMetadata(normalizedPath) else null
        val bytes =
            fetchKeepingEdits(provider, normalizedPath, localPath, entry, keepAside, unlisted) { println("Downloading $normalizedPath...") }
                ?: return SKIPPED_EXIT
        val modified = entry?.remoteModified ?: unlisted?.modified
        placeholder.restoreMtime(normalizedPath, modified)

        if (entry != null) {
            // gkrost/universal-drive-core#1250: the verb's download placed the content. Only beside its row: a
            // hydration_stats row without an alive sync_entries row is stale by the store's contract, and the
            // tombstone purge would take it back.
            db.recordHydrationPlacement(normalizedPath, PLACED_BY_HYDRATE)
            db.upsertEntry(
                entry.copy(
                    isHydrated = true,
                    localMtime =
                        java.nio.file.Files
                            .getLastModifiedTime(localPath)
                            .toMillis(),
                    localSize =
                        java.nio.file.Files
                            .size(localPath),
                    lastSynced = Instant.now(),
                ),
            )
        }
        println("Downloaded ${CliProgressReporter.formatSize(bytes)}")
        return 0
    }

    companion object {
        /** `get` named an excluded path and downloaded nothing. */
        const val EXCLUDED_EXIT = 1

        /** `get` on a folder skipped files whose download failed. */
        const val SKIPPED_EXIT = 1
    }
}

// #1450: the full content is at local. An absent file is no copy, and isSparse is false for it.
private fun PlaceholderManager.holdsFullCopy(
    local: java.nio.file.Path,
    remoteSize: Long,
): Boolean =
    java.nio.file.Files.isRegularFile(local, java.nio.file.LinkOption.NOFOLLOW_LINKS) && !isSparse(local, remoteSize)

// #1450: something other than a regular file (a directory, a link) sits where the file belongs.
private fun occupiedByNonFile(local: java.nio.file.Path): Boolean =
    java.nio.file.Files.exists(local, java.nio.file.LinkOption.NOFOLLOW_LINKS) &&
        !java.nio.file.Files.isRegularFile(local, java.nio.file.LinkOption.NOFOLLOW_LINKS)

// #1450: a link or a directory at a child's path is left alone, as for a single file. Returns the refused count and the rest.
private fun refuseOccupied(
    files: List<org.krost.unidrive.sync.model.SyncEntry>,
    placeholder: PlaceholderManager,
    excluded: (String) -> Boolean,
): Pair<Int, List<org.krost.unidrive.sync.model.SyncEntry>> {
    val (blocked, wanted) =
        files.filterNot { excluded(it.path) }.partition { occupiedByNonFile(placeholder.resolveLocal(it.path)) }
    blocked.forEach { refuseNonFile(it.path) }
    return blocked.size to wanted
}

internal typealias KeepAside = suspend (path: String, local: java.nio.file.Path) -> String?

private fun keepAsideOneAtATime(
    placeholder: PlaceholderManager,
    db: StateDatabase,
    conflictLog: ConflictLog,
): KeepAside {
    val turn = Mutex()
    return { path, local -> turn.withLock { placeholder.keepAsideAsConflictCopy(path, local, db, conflictLog) } }
}

internal suspend fun fetchKeepingEdits(
    provider: CloudProvider,
    path: String,
    local: java.nio.file.Path,
    row: org.krost.unidrive.sync.model.SyncEntry?,
    keepAside: KeepAside,
    unlisted: org.krost.unidrive.CloudItem? = null,
    announce: () -> Unit = {},
): Long? {
    val remoteId = row?.remoteId
    val remoteSize = row?.remoteSize ?: checkNotNull(unlisted).size
    val remoteHash = row?.remoteHash ?: unlisted?.hash
    suspend fun judge() = judgeUnvouchedBytes(local, row, remoteSize) { HashVerifier.compare(local, remoteHash, provider.hashAlgorithm()) }

    fun refused(verdict: UnvouchedBytes?): Boolean {
        val edited = verdict == UnvouchedBytes.EDITED
        if (edited) System.err.println("get: $path has local changes that were never synced; nothing was downloaded.")
        return edited
    }
    if (refused(judge())) return null
    announce()
    local.parent?.let { java.nio.file.Files.createDirectories(it) }
    val staging = local.resolveSibling(stagingSiblingName(local.fileName.toString(), ".mirror${FrozenNames.STAGING_SUFFIX}"))
    try {
        val bytes = if (remoteId != null) provider.downloadById(remoteId, path, staging) else provider.download(path, staging)
        val verdict = judge()
        if (refused(verdict)) return null
        if (verdict == UnvouchedBytes.UNPROVEN) {
            keepAside(path, local)?.let { System.err.println("get: $path was here already and could not be compared with the cloud's file; it is kept as $it") }
        }
        java.nio.file.Files.move(
            staging,
            local,
            java.nio.file.StandardCopyOption.ATOMIC_MOVE,
            java.nio.file.StandardCopyOption.REPLACE_EXISTING,
        )
        return bytes
    } finally {
        java.nio.file.Files.deleteIfExists(staging)
    }
}

private fun refuseNonFile(path: String): Int {
    System.err.println("get: $path is not a regular file in the sync root; nothing was downloaded.")
    return 1
}
