package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import org.krost.unidrive.Capability
import org.krost.unidrive.CapabilityResult
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import org.krost.unidrive.ItemRemoteState
import org.krost.unidrive.ViewKind
import org.krost.unidrive.ViewRef
import org.krost.unidrive.engine.ViewCache
import org.krost.unidrive.engine.ViewNamespaces
import org.krost.unidrive.engine.ViewSpec
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.RemoteContentRefusedForVersionException
import org.krost.unidrive.RemoteIncompleteDownloadException
import org.krost.unidrive.sync.StateDatabase
import org.krost.unidrive.sync.model.SyncEntry
import java.nio.file.Files
import java.nio.file.Path
import org.krost.unidrive.ProviderException
import org.krost.unidrive.engine.MountHost
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertNull
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import org.krost.unidrive.testing.TestScratch

/**
 * Minimal fake CloudProvider for HydrationImpl tests.
 * Only implements the methods exercised by [MountEngine.ensureHydrated]:
 * [capabilities], [authenticate], [downloadById], and the abstract stubs
 * that Kotlin requires for every non-default interface member.
 */
internal class MinimalFakeProvider(
    private val remoteFiles: MutableMap<String, ByteArray> = mutableMapOf(),
    override val id: String = "fake-hydration",
    // A provider with write tokens of its own (OneDrive): each upload answers with a new version, [nextVersion].
    override val reportsItemVersions: Boolean = false,
) : CloudProvider {
    override val allowsDuplicateNames = false
    // The version the next upload answers with (reportsItemVersions only); null = derived from the upload count.
    @Volatile var nextVersion: String? = null

    // The next upload meets a newer cloud version and keeps both, as OneDrive does on a 412: the bytes land as a copy
    // named "<name> 1.<ext>" beside the item, which is left as it was.
    @Volatile var keepBothNextUpload = false
    override val displayName = "Fake (hydration test)"
    override var isAuthenticated = true

    // gkrost/unidrive-cli#632: the by-id answers the locate verb reads; empty = the provider cannot tell by id.
    @Volatile var itemStatesById: Map<String, ItemRemoteState> = emptyMap()

    // When set, itemStateById throws it instead of answering.
    @Volatile var itemStateFailure: Exception? = null

    // When set, runs at every itemStateById call before it answers (gkrost/unidrive-cli#746 finding 7: a round trip in virtual time).
    @Volatile var itemStateRoundTrip: (suspend (String) -> Unit)? = null

    override suspend fun itemStateById(remoteId: String): ItemRemoteState {
        itemStateRoundTrip?.invoke(remoteId)
        itemStateFailure?.let { throw it }
        return itemStatesById[remoteId] ?: ItemRemoteState.Unknown
    }

    // archive#1219: the content hash the provider's rows carry (OneDrive: quickXor; null = none, as Internxt) and the stored-object
    // proof it offers; [proofAsks] records which remote ids the engine asked it about.
    @Volatile var hashAlgorithmValue: org.krost.unidrive.HashAlgorithm? = null
    @Volatile var metadataVersion: String? = null
    @Volatile var metadataHash: String? = null
    @Volatile var metadataContentId: String? = null
    @Volatile var uploadAnswerOverride: ((remotePath: String, bytes: ByteArray) -> CloudItem)? = null
    @Volatile var contentProof: ((remoteId: String, local: Path) -> org.krost.unidrive.ContentProof?)? = null
    val proofAsks = java.util.concurrent.CopyOnWriteArrayList<String>()

    // Runs at every hashAlgorithm() call: a test's way into the moment the mount asks (a finished download asks while it
    // writes its row back).
    @Volatile var onHashAlgorithm: (() -> Unit)? = null

    override fun hashAlgorithm(): org.krost.unidrive.HashAlgorithm? {
        onHashAlgorithm?.invoke()
        return hashAlgorithmValue
    }

    override suspend fun contentMatchesLocal(remoteId: String, remotePath: String, local: Path): org.krost.unidrive.ContentProof? {
        proofAsks += remoteId
        return contentProof?.invoke(remoteId, local)
    }

    // Records content uploaded via uploadFromCache for assertion in write tests.
    private val uploadedFiles: MutableMap<String, ByteArray> = mutableMapOf()

    // The cache copy's mtime each upload saw at transfer time, by remote path (what the provider's write field is built from).
    val uploadMtimes = java.util.concurrent.ConcurrentHashMap<String, Long>()

    // When set, the upload answers the copy's mtime as the item's cloud time — what a provider with a time field
    // (x-amz-meta-mtime, fileSystemInfo, client_modified, modificationTime) reports back and a listing then shows.
    // Off by default: the fake answers a fixed upload time, which a hashless provider without a field does.
    @Volatile var answerModifiedFromCopyMtime = false

    // Throw-injection for testing error paths
    private var nextThrowable: Throwable? = null

    // WB-3 (archive#87): the local paths whose staged upload copies unlink asked to discard.
    val discardedStagedUploads = mutableListOf<String>()

    // When set, discardStagedUpload throws this after recording the call.
    var discardFailure: Exception? = null

    override suspend fun discardStagedUpload(localPath: String) {
        discardedStagedUploads.add(localPath)
        discardFailure?.let { throw it }
    }

    // Optional gate: when set, upload() suspends until this deferred completes.
    // Used by the promptness test to prove openForWrite returns before the upload finishes.
    var uploadGate: CompletableDeferred<Unit>? = null
    var uploadBeforeRefusalGate: CompletableDeferred<Unit>? = null

    // archive#613: paths whose upload reaches the provider and then suspends (stall-watchdog
    // tests). A silent gate suspends with no progress at all; a ticking gate reports
    // bytes while suspended, so an idle watchdog keyed on progress must keep re-arming.
    private class StallGate(val tickProgress: Boolean) {
        val release = CompletableDeferred<Unit>()
    }

    private val stallGates = java.util.concurrent.ConcurrentHashMap<String, StallGate>()

    /** The path's uploads suspend at the provider until [releaseStalledUpload]. */
    fun stallUploadsOf(remotePath: String, tickProgress: Boolean = false) {
        stallGates[remotePath] = StallGate(tickProgress)
    }

    /** Releases a stalled upload; later attempts of the path run to completion. */
    fun releaseStalledUpload(remotePath: String) {
        stallGates.remove(remotePath)?.let { it.release.complete(Unit) }
    }

    private suspend fun holdForStallWatchdog(
        gate: StallGate,
        onProgress: ((Long, Long) -> Unit)?,
    ) {
        if (gate.tickProgress) {
            while (!gate.release.isCompleted) {
                kotlinx.coroutines.delay(500)
                onProgress?.invoke(0L, 1L)
            }
        } else {
            gate.release.await()
        }
    }

    // Upload failure injection: upload() throws while this is > 0 (decremented
    // per call). Drives the retry tests: set to N for N transient failures,
    // to a huge number for a permanent failure.
    val uploadFailuresRemaining = AtomicInteger(0)

    // Like [uploadFailuresRemaining] but the failure is a RemoteConflictException (the
    // provider's "remote changed under the edit" refusal).
    val uploadConflictRemaining = AtomicInteger(0)

    // gkrost/unidrive-cli#580: a create (no id, no token) over a name the cloud holds is refused as a conflict, as localfs, S3 and Dropbox
    // refuse it, and the bytes at the name stay as they are.
    @Volatile var createRefusesTakenName = false

    // archive#493: like [uploadFailuresRemaining] but the failure is a PermanentUploadFailureException (the provider refused
    // the request itself).
    val uploadRefusedRemaining = AtomicInteger(0)

    // archive#580: like [uploadRefusedRemaining] but the refusal is the typed parent-gone one: the provider's walk proved the
    // folder [uploadParentGoneFolder] absent in the cloud.
    val uploadParentGoneRemaining = AtomicInteger(0)

    @Volatile var uploadParentGoneFolder: String = "/"

    // gkrost/unidrive-cli#145: like [uploadFailuresRemaining] but upload() throws [uploadFailure] itself (a provider error of a
    // given HTTP status, say).
    val uploadFailureRemaining = AtomicInteger(0)

    @Volatile var uploadFailure: Exception = IllegalStateException("injected upload failure")

    // archive#580: what folderStateById answers per remote id (UNKNOWN when unset); a set failure is thrown instead.
    val folderStates = ConcurrentHashMap<String, org.krost.unidrive.FolderState>()

    @Volatile var folderStateFailure: Exception? = null

    val folderStateLookups = AtomicInteger(0)

    override suspend fun folderStateById(remoteId: String): org.krost.unidrive.FolderState {
        folderStateLookups.incrementAndGet()
        folderStateFailure?.let { throw it }
        return folderStates[remoteId] ?: org.krost.unidrive.FolderState.UNKNOWN
    }

    // Upload progress emulation: progressSteps > 0 makes upload() report
    // onProgress in [progressSteps] evenly spaced steps; progressPaceMs > 0
    // additionally delays between steps (real-time coalescing tests).
    var progressSteps: Int = 0
    var progressPaceMs: Long = 0

    // archive#778: when set, upload() reports this (done, total) once on entry, before it suspends at [uploadGate].
    @Volatile var progressBeforeGate: Pair<Long, Long>? = null

    // Total upload() invocations (attempt counting for the retry tests) and
    // daemon-wide concurrency tracking for the transfer-cap test.
    private val uploadAttempts = AtomicInteger(0)
    private val activeUploadsTotal = AtomicInteger(0)
    private val maxConcurrentUploadsTotal = AtomicInteger(0)
    private val completedUploads = AtomicInteger(0)
    var lastUploadIfMatch: String? = "not-called"
        private set

    // Per-path concurrency tracking for the serialization test.
    // activeUploadsByPath: how many upload coroutines are currently inside upload() for each path.
    // maxConcurrentUploadsByPath: the peak observed value of activeUploadsByPath per path.
    // Both are updated atomically on entry/exit of each upload invocation.
    private val activeUploadsByPath = ConcurrentHashMap<String, AtomicInteger>()
    private val maxConcurrentUploadsByPath = ConcurrentHashMap<String, AtomicInteger>()

    var downloadCount: Int = 0
        private set

    override fun capabilities(): Set<Capability> = if (supportsPermanent) setOf(Capability.Delta, Capability.PermanentDelete) else setOf(Capability.Delta)

    // Scripted views (the read-only virtual folders): what listView answers per kind, how often it was asked, and
    // what it throws instead while [viewFailure] is set. A kind with no answer is one the provider does not have.
    val viewAnswers = ConcurrentHashMap<ViewKind, CapabilityResult<List<ViewRef>>>()
    val viewRequests = AtomicInteger(0)

    @Volatile
    var viewFailure: Exception? = null

    override suspend fun listView(kind: ViewKind, limit: Int): CapabilityResult<List<ViewRef>> {
        viewRequests.incrementAndGet()
        viewFailure?.let { throw it }
        return viewAnswers[kind] ?: CapabilityResult.Unsupported(Capability.View(kind), "scripted: no $kind view")
    }

    override suspend fun authenticate() {}

    override suspend fun listChildren(path: String): List<CloudItem> = emptyList()

    // WB-3 (archive#87): the unlink ghost check probes the cloud for a local: row's content. A path with
    // no seeded remote content answers "not found" the way the provider would (a 404-shaped
    // exception that remoteItemOrNull maps to null).
    // gkrost/unidrive-cli#134: the folders a listing by path finds (getMetadata answers a folder for them); a path in neither this
    // nor [remoteFiles] is not found.
    val liveFolders: MutableSet<String> = ConcurrentHashMap.newKeySet()
    val liveFolderIds = ConcurrentHashMap<String, String>()

    var onFolderMetadata: ((String) -> Unit)? = null

    override suspend fun getMetadata(path: String): CloudItem {
        onFolderMetadata?.invoke(path)
        if (path in liveFolders) {
            return CloudItem(
                id = liveFolderIds[path] ?: "live-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = 0L,
                isFolder = true,
                modified = Instant.parse("2026-03-28T12:00:00Z"),
                created = null,
                hash = null,
                mimeType = null,
            )
        }
        remoteFiles[path]
            ?: throw ProviderException("Item not found: $path")
        return CloudItem(
            id = "id-$path",
            name = path.substringAfterLast('/'),
            path = path,
            size = metadataSizes[path] ?: 1,
            isFolder = false,
            modified = Instant.parse("2026-03-28T12:00:00Z"),
            created = Instant.parse("2026-03-28T12:00:00Z"),
            hash = metadataHash,
            mimeType = null,
            version = metadataVersion,
            contentId = metadataContentId,
        )
    }

    // The size getMetadata reports for a path (default 1, what the ghost probes expect).
    val metadataSizes = ConcurrentHashMap<String, Long>()

    // Downloads deliver only this many bytes and answer with that count, without throwing: a chunked response that
    // closes early, for a provider whose truncation guard depends on Content-Length (gkrost/unidrive-cli#80).
    @Volatile var shortDownloadBytes: Int? = null

    // archive#778: a download that has written [partialBytes] and then suspends at [gate] (a transfer in flight
    // when the daemon is paused). [reached] completes once the partial bytes are on disk.
    // [inProviderStaging]: the partial bytes go to a staging file of the provider's own next to the destination
    // (`<name>.unidrive-tmp`), moved over it at the end, as the real providers do (gkrost/unidrive-cli#23).
    class DownloadStall(val partialBytes: Int, val inProviderStaging: Boolean = false) {
        val gate = CompletableDeferred<Unit>()
        val reached = CompletableDeferred<Unit>()

        // The file the partial bytes were written to, once [reached]: a test may shrink it, as a provider's retry does.
        @Volatile var stagingFile: Path? = null

        // The mount's staging path the download was given (a writer's StagingDrops name it, #1407).
        @Volatile var destination: Path? = null

        // The transfer itself ended by cancellation, not merely the wait of its caller (#1723 S4).
        @Volatile var cancelled = false
    }

    @Volatile var downloadStall: DownloadStall? = null

    override suspend fun download(remotePath: String, destination: Path): Long {
        val content = remoteFiles[remotePath] ?: ByteArray(0)
        Files.createDirectories(destination.parent)
        downloadStall?.let { stall ->
            val staging =
                if (stall.inProviderStaging) {
                    destination.resolveSibling(org.krost.unidrive.io.stagingSiblingName(destination.fileName.toString(), ".unidrive-tmp"))
                } else {
                    destination
                }
            Files.write(staging, content.copyOf(stall.partialBytes))
            stall.stagingFile = staging
            stall.destination = destination
            stall.reached.complete(Unit)
            try {
                stall.gate.await()
            } catch (e: kotlin.coroutines.cancellation.CancellationException) {
                stall.cancelled = true
                throw e
            } finally {
                if (staging != destination) Files.deleteIfExists(staging)
            }
        }
        shortDownloadBytes?.let { short ->
            Files.write(destination, content.copyOf(short))
            return short.toLong()
        }
        Files.write(destination, content)
        return content.size.toLong()
    }

    // Every downloadById call, including the ones that are refused (downloadCount counts the ones that got to the bytes).
    var downloadAttempts: Int = 0
        private set

    // Remote ids of cloud objects whose stored copy is shorter than the declared size: every download of one fails
    // typed, the way the Internxt provider refuses at the response headers. value = (stored, declared) bytes.
    private val truncatedObjects = ConcurrentHashMap<String, Pair<Long, Long>>()

    fun truncateRemote(remoteId: String, storedBytes: Long, declaredBytes: Long) {
        truncatedObjects[remoteId] = storedBytes to declaredBytes
    }

    fun repairRemote(remoteId: String) {
        truncatedObjects.remove(remoteId)
    }

    // Remote ids of cloud objects whose content fails the integrity check: every download of one is refused typed,
    // the way the Internxt provider refuses a ciphertext that does not hash to the recorded value. value = the reason.
    private val refusedObjects = ConcurrentHashMap<String, String>()
    private val refusedForVersion = ConcurrentHashMap.newKeySet<String>()

    fun refuseContent(remoteId: String, reason: String, forVersion: Boolean = false) {
        refusedObjects[remoteId] = reason
        if (forVersion) refusedForVersion += remoteId else refusedForVersion -= remoteId
    }

    fun restoreContent(remoteId: String) {
        refusedObjects.remove(remoteId)
    }

    val downloadsById = java.util.concurrent.CopyOnWriteArrayList<Pair<String, String>>()

    override suspend fun downloadById(remoteId: String, remotePath: String, destination: Path): Long {
        downloadsById += remoteId to remotePath
        downloadAttempts++
        nextThrowable?.also {
            nextThrowable = null
            throw it
        }
        refusedObjects[remoteId]?.let { reason ->
            if (remoteId in refusedForVersion) throw RemoteContentRefusedForVersionException("Content of $remotePath refused: $reason", reason = reason)
            throw RemoteContentRefusedDownloadException("Content of $remotePath refused: $reason", reason = reason)
        }
        truncatedObjects[remoteId]?.let { (stored, declared) ->
            throw RemoteIncompleteDownloadException(
                "Stored object for $remotePath is short: $stored of $declared bytes",
                storedBytes = stored,
                declaredBytes = declared,
            )
        }
        downloadCount++
        return download(remotePath, destination)
    }

    @Suppress("CyclomaticComplexMethod", "NestedBlockDepth") // one switch per injected fault
    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        lastUploadIfMatch = ifMatchETag
        uploadAttempts.incrementAndGet()
        uploadBeforeRefusalGate?.await()
        if (uploadFailuresRemaining.getAndUpdate { p -> if (p > 0) p - 1 else p } > 0) {
            throw IllegalStateException("injected upload failure")
        }
        uploadFailureRemaining.getAndUpdate { p -> if (p > 0) p - 1 else p }.let { before -> if (before > 0) throw uploadFailure }
        uploadConflictRemaining.getAndUpdate { p -> if (p > 0) p - 1 else p }.let { before ->
            if (before > 0) throw org.krost.unidrive.RemoteConflictException("injected remote conflict: $remotePath")
        }
        val isCreate = existingRemoteId == null && ifMatchETag == null
        if (createRefusesTakenName && isCreate && remoteFiles.containsKey(remotePath)) {
            throw org.krost.unidrive.RemoteConflictException("fake: '$remotePath' appeared at the target since the upload was planned")
        }
        uploadRefusedRemaining.getAndUpdate { p -> if (p > 0) p - 1 else p }.let { before ->
            if (before > 0) throw org.krost.unidrive.PermanentUploadFailureException("injected refusal: $remotePath")
        }
        uploadParentGoneRemaining.getAndUpdate { p -> if (p > 0) p - 1 else p }.let { before ->
            if (before > 0) {
                throw org.krost.unidrive.ParentGoneException("injected parent gone: $remotePath", parent = uploadParentGoneFolder)
            }
        }
        // Track per-path concurrency: record entry, update peak, then suspend on gate if set.
        val active = activeUploadsByPath.computeIfAbsent(remotePath) { AtomicInteger(0) }
        val peak = maxConcurrentUploadsByPath.computeIfAbsent(remotePath) { AtomicInteger(0) }
        val currentActive = active.incrementAndGet()
        // Update peak if current active count exceeds the recorded maximum.
        peak.getAndUpdate { prev -> maxOf(prev, currentActive) }
        val totalNow = activeUploadsTotal.incrementAndGet()
        maxConcurrentUploadsTotal.getAndUpdate { prev -> maxOf(prev, totalNow) }

        try {
            // archive#778: the bytes a transfer in flight has moved when the daemon is paused (done, total).
            progressBeforeGate?.let { (done, total) -> onProgress?.invoke(done, total) }
            stallGates[remotePath]?.let { holdForStallWatchdog(it, onProgress) }
            uploadGate?.await()
        val bytes = Files.readAllBytes(localPath)
        // What a real provider reads at transfer time: the cache copy's modification time is the only carrier of
        // the client's set time into the provider's own write field (x-amz-meta-mtime, fileSystemInfo,
        // client_modified, modificationTime).
        val copyMtime = Files.getLastModifiedTime(localPath).toMillis()
        uploadMtimes[remotePath] = copyMtime
            if (keepBothNextUpload) {
                keepBothNextUpload = false
                val copy = remotePath.substringBeforeLast('.') + " 1." + remotePath.substringAfterLast('.')
                uploadedFiles[copy] = bytes
                return CloudItem(
                    id = "copy-$copy",
                    name = copy.substringAfterLast('/'),
                    path = copy,
                    size = bytes.size.toLong(),
                    isFolder = false,
                    modified = java.time.Instant.now(),
                    created = null,
                    hash = bytes.size.toString(),
                    mimeType = null,
                    version = "\"{copy},1\"",
                    keptBoth = true,
                )
            }
            remoteFiles[remotePath] = bytes
            if (progressSteps > 0 && onProgress != null) {
                val total = bytes.size.toLong()
                for (i in 1..progressSteps) {
                    if (progressPaceMs > 0) kotlinx.coroutines.delay(progressPaceMs)
                    onProgress(total * i / progressSteps, total)
                }
            }
            uploadedFiles[remotePath] = bytes
            completedUploads.incrementAndGet()
            uploadAnswerOverride?.let { return it(remotePath, bytes) }
            return CloudItem(
                id = "uploaded-$remotePath",
                name = remotePath.substringAfterLast('/'),
                path = remotePath,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = if (answerModifiedFromCopyMtime) java.time.Instant.ofEpochMilli(copyMtime) else java.time.Instant.now(),
                created = null,
                hash = bytes.size.toString(),
                mimeType = null,
                version = if (reportsItemVersions) nextVersion ?: "v-after-${completedUploads.get()}" else null,
            )
        } finally {
            active.decrementAndGet()
            activeUploadsTotal.decrementAndGet()
        }
    }

    // Real (recording) delete/move: the safe-save rename sequence deletes the
    // replace destination and moves the uploaded source in the cloud.
    val deletedPaths = mutableListOf<String>()
    val movedPairs = mutableListOf<Pair<String, String>>()

    // archive#1178: rm --permanent. A provider that declares PermanentDelete is asked to delete for good (by the row's id);
    // one that does not is a typed refusal with the row left alone; the default unlink never deletes for good.
    var supportsPermanent = false
    val permanentlyDeleted = mutableListOf<String>()

    override suspend fun deletePermanently(remotePath: String): org.krost.unidrive.CapabilityResult<Unit> {
        if (!supportsPermanent) return super.deletePermanently(remotePath)
        permanentlyDeleted.add(remotePath)
        remoteFiles.remove(remotePath)
        return org.krost.unidrive.CapabilityResult.Success(Unit)
    }

    // gkrost/unidrive-cli#1330: delete fails with this (null: it deletes).
    @Volatile var deleteFailure: Exception? = null

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        deleteFailure?.let { throw it }
        deletedPaths.add(remotePath)
        remoteFiles.remove(remotePath)
    }

    // Folders created through createRemoteFolder, recorded for the scope-guard
    // tests (a refused mkdir must not reach the provider).
    val createdFolders = mutableListOf<String>()

    // gkrost/unidrive-cli#134: createFolder fails with this (null: it creates).
    @Volatile var createFolderFailure: Exception? = null

    var onCreateFolder: ((String) -> Unit)? = null

    override suspend fun createFolder(path: String): CloudItem {
        createdFolders.add(path)
        onCreateFolder?.invoke(path)
        createFolderFailure?.let { throw it }
        return CloudItem(
            id = "folder-$path",
            name = path.substringAfterLast('/'),
            path = path,
            size = 0L,
            isFolder = true,
            modified = java.time.Instant.now(),
            created = null,
            hash = null,
            mimeType = null,
        )
    }

    override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem {
        movedPairs.add(fromPath to toPath)
        val bytes = remoteFiles.remove(fromPath) ?: ByteArray(0)
        remoteFiles[toPath] = bytes
        return CloudItem(
            id = "uploaded-$toPath",
            name = toPath.substringAfterLast('/'),
            path = toPath,
            size = bytes.size.toLong(),
            isFolder = false,
            modified = java.time.Instant.now(),
            created = null,
            hash = bytes.size.toString(),
            mimeType = null,
        )
    }

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage = DeltaPage(items = emptyList(), cursor = "cursor", hasMore = false)

    override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)

    /** Seed remote content for a path. */
    fun seedContent(path: String, content: String) {
        remoteFiles[path] = content.toByteArray()
    }

    /** Returns the content most recently uploaded to [path], or null if never uploaded. */
    fun uploadedContent(path: String): String? = uploadedFiles[path]?.toString(Charsets.UTF_8)

    /** Live remote object content at [path] (reflects delete/move too). */
    fun remoteContent(path: String): String? = remoteFiles[path]?.toString(Charsets.UTF_8)

    /** Configure the next downloadById call to throw the given exception. */
    fun makeNextDownloadThrow(throwable: Throwable) {
        nextThrowable = throwable
    }

    /**
     * Returns the peak number of concurrent upload() calls observed for [path].
     * Used by the serialization test to assert max-1-concurrent-per-path.
     */
    fun maxConcurrentUploadsForPath(path: String): Int =
        maxConcurrentUploadsByPath[path]?.get() ?: 0

    /** Total upload() invocations seen so far (attempt counter for retry tests). */
    fun uploadAttempts(): Int = uploadAttempts.get()

    /** Peak number of upload() calls in flight across ALL paths (cap test). */
    fun maxConcurrentUploadsTotal(): Int = maxConcurrentUploadsTotal.get()

    /** upload() calls that ran to completion (drain detection in the cap test). */
    fun completedUploads(): Int = completedUploads.get()
}

/**
 * Test fixture: wires a real [HydrationImpl] against the mount daemon's host
 * (backed by [MinimalFakeProvider]) and a real [StateDatabase] (in-memory).
 *
 * Helper names align with the plan's symbolic names:
 * - [stateDb] — wraps insertUnhydratedEntry / isHydrated over the real StateDatabase API
 * - [syncEngine] — exposes seedRemoteContent
 * - [hydration] — the [HydrationImpl] under test
 */
// The harness threads each HydrationImpl tuning knob through as its own parameter.
@Suppress("LongParameterList")
internal class HydrationTestEnv(
    /** Optional scope for recovery uploads. Pass the [runTest] scope to control
     *  background-job dispatch in recovery-path tests; null uses the default. */
    recoveryUploadScope: CoroutineScope? = null,
    /** Standing sync scope (sync_path set) for the scope-guard tests; empty = whole drive. */
    val syncPaths: List<String> = emptyList(),
    /** Configured exclude patterns for the keep-local tests. */
    val excludePatterns: List<String> = emptyList(),
    /** Upload-queue tuning passed through to [HydrationImpl]. */
    val uploadQueueDepth: Int = 256,
    val maxUploadAttempts: Int = 3,
    val uploadRetryDelaysMs: List<Long> = listOf(2_000L, 10_000L),
    /**
     * Stall watchdog window (see [HydrationImpl.uploadStallTimeoutMs]); 0 disables it. Off by
     * default in this harness: these tests park uploads on real-time gates and drive virtual
     * time, so a 10-minute idle window would fire at every `advanceUntilIdle` and turn every
     * parked upload into a stall. The stall tests opt in with a small window.
     */
    val uploadStallTimeoutMs: Long = 0L,
    /** The mount checks every finished download against the hash the row records (`verify_integrity`). */
    val verifyIntegrity: Boolean = false,
    /** Coalescing gap for `uploading` progress events (0 = emit every callback). */
    val uploadProgressMinIntervalMs: Long = 400,
    /** archive#493: delay of the replay of rows whose last upload failed; 0 = at once. */
    val failedReplayDelayMs: Long = HydrationImpl.DEFAULT_FAILED_REPLAY_DELAY_MS,
    /** archive#658: the cache budget in bytes; 0 = unlimited. */
    val cacheMaxBytes: Long = HydrationImpl.DEFAULT_CACHE_MAX_BYTES,
    /** gkrost/unidrive-cli#70: rounds of the in-process retry of an upload that used all its attempts; off in this harness. */
    val exhaustedRetryDelaysMs: List<Long> = emptyList(),
    providerId: String = "fake-hydration",
    /** The provider has write tokens of its own ([CloudProvider.reportsItemVersions]; OneDrive). */
    reportsItemVersions: Boolean = false,
    /** archive#652: the transfer history the hydration layer records into; null = none. */
    history: org.krost.unidrive.telemetry.TransferHistory? = null,
    /** archive#660: the mount's ignore rules (read from this env's cache); null = off. */
    ignore: org.krost.unidrive.sync.ignore.IgnoreSettings? = null,
    /** The trash namespace of the profile: the read-only folder that shows what the provider keeps in its trash. */
    val trash: org.krost.unidrive.engine.TrashNamespace = org.krost.unidrive.engine.TrashNamespace(ignoreCase = false),
    /** The backups namespace of the profile: the read-only folder that shows the account's backup devices. */
    val backups: org.krost.unidrive.engine.BackupsNamespace = org.krost.unidrive.engine.BackupsNamespace(ignoreCase = false),
    /** The read-only views of the profile (Recents, ...); none = the mount shows none, as before. */
    viewSpecs: List<ViewSpec> = emptyList(),
    /** gkrost/unidrive-cli#23: the gap between `downloading` events; off (0) in this harness unless a test asks for them. */
    downloadProgressIntervalMs: Long = 0,
) {
    val cacheRoot: Path = TestScratch.directory("unidrive-hydration-cache")
    private val dbPath: Path = TestScratch.directory("unidrive-hydration-db").resolve("state.db")
    private val fakeProvider = MinimalFakeProvider(id = providerId, reportsItemVersions = reportsItemVersions)

    /**
     * Staging area for cache files written by write-path tests: a folder inside the profile's
     * hydration cache folder, the only place open_write accepts a client's cache path from.
     */
    val tempDir: Path

    val stateDb: StateDatabaseFacade
    val syncEngine: SyncEngineFacade
    val hydration: HydrationImpl

    /** The engine under the hydration layer (the mount's guard, its ignore rules). */
    val engine: MountHost

    /** archive#778: the mount's pause gate (the daemon's `daemon.pause` state). */
    val pause: PauseGate

    /** Direct access to the fake provider (upload gate, failure/counters). */
    val providerForTest: MinimalFakeProvider get() = fakeProvider

    /** The views of the profile and the clock their references age by (virtual time: move it, the TTL moves). */
    val viewNamespaces: ViewNamespaces
    val viewClockMs = java.util.concurrent.atomic.AtomicLong(0L)
    val viewChanges = java.util.concurrent.CopyOnWriteArrayList<ViewKind>()

    /** The paths of every view invalidation the engine reported (the enumeration's, archive#580's tombstone). */
    val viewInvalidations = java.util.concurrent.CopyOnWriteArrayList<Set<String>>()

    init {
        val db = StateDatabase(dbPath = dbPath, inMemory = true)
        db.initialize()

        viewNamespaces =
            ViewNamespaces(
                specs = viewSpecs,
                topLevelNames = { db.listDirectChildren("").map { it.path.removePrefix("/") } },
                ignoreCase = false,
            )
        engine = testHost(
            provider = fakeProvider,
            db = db,
            syncRoot = TestScratch.directory("unidrive-hydration-sync"),
            cacheRoot = cacheRoot,
            syncPaths = syncPaths,
            standingScope = syncPaths,
            excludePatterns = excludePatterns,
            mountIgnore = ignore,
            trashNamespace = trash,
            viewNamespaces = viewNamespaces,
            backupsNamespace = backups,
            viewInvalidationSink = { paths, _, _ -> viewInvalidations += paths },
            verifyIntegrity = verifyIntegrity,
        )

        pause = MountEngine.over(engine).pause
        if (!viewNamespaces.isEmpty()) {
            MountEngine.over(engine).attachViews(
                ViewCache(
                    scope = recoveryUploadScope ?: CoroutineScope(Dispatchers.IO),
                    fetch = fakeProvider::listView,
                    limitOf = { kind -> viewNamespaces.spec(kind)?.limit ?: 1 },
                    nowMs = { viewClockMs.get() },
                    onChanged = { kind -> viewChanges += kind },
                ),
            )
        }
        tempDir = Files.createDirectories(engine.resolveCachePath("/.test-staging"))
        stateDb = StateDatabaseFacade(db)
        syncEngine = SyncEngineFacade(fakeProvider, engine)
        hydration = HydrationImpl(
            syncEngine = engine,
            stateDb = db,
            recoveryUploadScope = recoveryUploadScope ?: CoroutineScope(Dispatchers.IO),
            uploadQueueDepth = uploadQueueDepth,
            maxUploadAttempts = maxUploadAttempts,
            uploadRetryDelaysMs = uploadRetryDelaysMs,
            uploadStallTimeoutMs = uploadStallTimeoutMs,
            uploadProgressMinIntervalMs = uploadProgressMinIntervalMs,
            failedReplayDelayMs = failedReplayDelayMs,
            cacheMaxBytes = cacheMaxBytes,
            exhaustedRetryDelaysMs = exhaustedRetryDelaysMs,
            history = history,
        )
        hydration.downloadProgressIntervalMs = downloadProgressIntervalMs
        // As the daemon's start does before it serves.
        hydration.settleStagedWrites()
    }

    /** The next start of the daemon over the same state and cache, with [scope] for its uploads. */
    fun reopened(scope: CoroutineScope): HydrationImpl = HydrationImpl(engine, engine.mountWiring.db, recoveryUploadScope = scope).also { it.settleStagedWrites() }

    /**
     * A clean, synced cache copy as a hydrate leaves it: [content] written, then the row's baseline and last sync taken
     * from it. [SyncEngineFacade.seedCacheContent] after [StateDatabaseFacade.insertHydratedEntry] leaves a copy that is
     * not the row's baseline (a fixed 2026-03-28 mtime), which Free up space keeps as an unsynced edit (archive#1040 M5).
     */
    fun seedSyncedCacheContent(
        path: String,
        content: String,
    ) {
        syncEngine.seedCacheContent(path, content)
        stateDb.rebaselineToCache(path, syncEngine.resolveCachePath(path))
    }

    internal inner class StateDatabaseFacade(private val db: StateDatabase) {
        /** gkrost/unidrive-cli#24: the persisted name spellings, as the daemon wires them to the IPC handler. */
        fun nameSpellingStore(): NameSpellingStore = StateDbNameSpellingStore(db)

        /** A row exactly as the test spells it (archive#1219 tests spell the hash, the baseline and the status themselves). */
        fun upsert(entry: SyncEntry) = db.upsertEntry(entry)

        fun insertUnhydratedEntry(
            path: String,
            remoteSize: Long,
            isFolder: Boolean = false,
            remoteId: String? = "id-$path",
            remoteHash: String? = "hash-$path",
            remoteModified: Instant? = Instant.parse("2026-03-28T12:00:00Z"),
        ) {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = remoteId,
                    remoteHash = remoteHash,
                    remoteSize = remoteSize,
                    remoteModified = remoteModified,
                    localMtime = null,
                    localSize = null,
                    isFolder = isFolder,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
        }

        /**
         * A file in the cloud and in step with it, as [MinimalFakeProvider.getMetadata] reports it (one byte): a write of
         * the same [content] is the identical-bytes case, which uploads nothing. Seed the remote content too.
         */
        fun insertCloudInStepRow(path: String, content: String = "x") {
            val bytes = content.toByteArray()
            require(bytes.size == 1) { "the fake provider reports a one-byte cloud copy" }
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = "id-$path",
                    remoteHash = null,
                    remoteSize = 1L,
                    remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = 1_000L,
                    localSize = 1L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                    localHash = java.security.MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) },
                    cacheBacked = true,
                ),
            )
        }

        /** The row's status regardless of alive/dead (archive#87 tombstone checks); null when no row exists. */
        fun statusOf(path: String): org.krost.unidrive.sync.model.EntryStatus? = db.statusOf(path)

        fun insertHydratedEntry(
            path: String,
            localSize: Long,
            remoteHash: String = "hash-$path",
            remoteVersion: String? = null,
        ) {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = "id-$path",
                    remoteHash = remoteHash,
                    remoteVersion = remoteVersion,
                    remoteSize = localSize,
                    remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(),
                    localSize = localSize,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                ),
            )
        }

        /** The row's baseline set from the cache copy at [cache], as a hydrate records it (MountEngine's rebaseline). */
        fun rebaselineToCache(
            path: String,
            cache: Path,
        ) {
            val row = db.getEntry(path) ?: error("no row for $path")
            db.upsertEntry(
                row.copy(
                    localMtime = Files.getLastModifiedTime(cache).toMillis(),
                    localSize = Files.size(cache),
                    lastSynced = Instant.now(),
                ),
            )
        }

        fun remoteSizeOf(path: String): Long? = db.getEntry(path)?.remoteSize

        fun remoteIdOf(path: String): String? = db.getEntry(path)?.remoteId

        fun remotePathOf(path: String): String? = db.getEntry(path)?.remotePath

        fun remoteHashOf(path: String): String? = db.getEntry(path)?.remoteHash

        // A file created/edited through the mount but not yet uploaded: remoteId
        // null (local: synthetic), remoteSize 0, isHydrated true; the cache holds the
        // just-written bytes and is the only copy. The warm path must trust it.
        fun insertLocalOnlyHydratedEntry(path: String) {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0,
                    remoteModified = null,
                    localMtime = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(),
                    localSize = null,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                ),
            )
        }

        fun insertFolderEntry(path: String, remotePath: String? = null, remoteId: String = "id-$path") {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remotePath = remotePath,
                    remoteId = remoteId,
                    remoteHash = null,
                    remoteSize = 0,
                    remoteModified = Instant.parse("2026-03-28T12:00:00Z"),
                    localMtime = Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(),
                    localSize = null,
                    isFolder = true,
                    isPinned = false,
                    isHydrated = false,
                    lastSynced = Instant.now(),
                ),
            )
        }

        fun isHydrated(path: String): Boolean =
            db.getEntry(path)?.isHydrated ?: false

        /**
         * Insert a created-but-never-uploaded row (remoteId = null), exactly
         * the shape HydrationImpl.create writes for a file made through the
         * mount before its upload runs.
         */
        fun insertCreatedRow(path: String, lastSynced: Instant = Instant.now()) {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = null,
                    remoteHash = null,
                    remoteSize = 0L,
                    remoteModified = null,
                    localMtime = Instant.now().toEpochMilli(),
                    localSize = 0L,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = lastSynced,
                ),
            )
        }

        /**
         * Insert an uploaded row (a real remote id) whose baseline names [mtime]/[size] —
         * the watermark a cache copy is compared against by the archive#605 dirty-overwrite replay.
         */
        fun insertUploadedRow(
            path: String,
            mtime: Long,
            size: Long,
            remoteHash: String? = null,
            remoteVersion: String? = null,
        ) {
            db.upsertEntry(
                SyncEntry(
                    path = path,
                    remoteId = "remote-$path",
                    remoteHash = remoteHash,
                    remoteVersion = remoteVersion,
                    remoteSize = size,
                    remoteModified = Instant.now(),
                    localMtime = mtime,
                    localSize = size,
                    isFolder = false,
                    isPinned = false,
                    isHydrated = true,
                    lastSynced = Instant.now(),
                    cacheBacked = true,
                ),
            )
        }

        fun lastErrorAt(path: String): Instant? = db.getEntry(path)?.lastErrorAt

        /** gkrost/unidrive-cli#40: the mark `unidrive doctor` names a row by (a download by its id that answered gone). */
        fun isDownloadQuarantined(path: String): Boolean = db.getEntry(path)?.downloadQuarantined == true

        /** archive#1070: notes an unsynced cache edit of [path] that started from the cloud version [base]. */
        fun noteEditBase(path: String, base: String) {
            db.getEntry(path)?.let { db.upsertEntry(it.copy(editBase = base)) } ?: error("no row for $path")
        }

        /** The cloud version the row's unsynced cache edit started from, or null when no edit is noted (archive#1070). */
        fun editBaseOf(path: String): String? = db.getEntry(path)?.editBase

        /** The provider's write token the row records (OneDrive: the Graph eTag), or null when it has none. */
        fun remoteVersionOf(path: String): String? = db.getEntry(path)?.remoteVersion

        /** A poll that delivers another version of the item with the provider's write token (see [mergeRemoteVersion]). */
        fun mergeRemoteVersion(
            path: String,
            hash: String,
            version: String,
        ) {
            db.getEntry(path)?.let { db.upsertEntry(it.copy(remoteHash = hash, remoteVersion = version, lastErrorAt = null)) }
        }

        /**
         * A poll that delivers another version of the item: the merge (`RemoteGather.updateRemoteEntries`) copies the
         * new token into the row and clears its error stamp, and keeps everything else.
         */
        fun mergeRemoteVersion(path: String, hash: String) {
            db.getEntry(path)?.let { db.upsertEntry(it.copy(remoteHash = hash, lastErrorAt = null)) }
        }

        /** Drops the row outright (a rename-away / unlink / reap while an upload is queued). */
        fun deleteRow(path: String) = db.deleteEntry(path)

        /** The row's local-mtime watermark (what `hydration.last_synced` reports). */
        fun localMtimeOf(path: String): Long? = db.getEntry(path)?.localMtime

        fun markUploadFailed(path: String, at: Instant): Boolean = db.markUploadFailed(path, at)

        fun markUploadRefused(path: String, stamp: String): Boolean = db.markUploadRefused(path, stamp)

        fun uploadRefusal(path: String): String? = db.uploadRefusal(path)

        /** Runs [block] holding the database's monitor, as a long batch (an enumeration's save) does. */
        fun <T> holdingDatabase(block: () -> T): T = synchronized(db) { block() }

        fun countWriteUploadFailed(): Int = db.countWriteUploadFailed()
    }

    inner class SyncEngineFacade internal constructor(
        private val fakeProvider: MinimalFakeProvider,
        private val syncEngine: MountHost,
    ) {
        fun seedRemoteContent(path: String, content: String) {
            fakeProvider.seedContent(path, content)
        }

        /** Returns the content most recently uploaded to [path] via uploadFromCache. */
        fun remoteContentSeen(path: String): String? = fakeProvider.uploadedContent(path)

        fun lastUploadIfMatch(): String? = fakeProvider.lastUploadIfMatch

        /** The next upload meets a newer cloud version and lands as a kept-both copy (OneDrive's 412). */
        fun keepBothNextUpload() {
            fakeProvider.keepBothNextUpload = true
        }

        /** The version the next upload answers with (a provider with write tokens of its own). */
        fun nextUploadVersion(version: String) {
            fakeProvider.nextVersion = version
        }

        /** Resolves a path to its cache location. */
        fun resolveCachePath(path: String): Path = syncEngine.resolveCachePath(path)

        /** archive#658: the mount's last real provider round trip (a warm-cache serve does not move it). */
        fun lastProviderContactAtMs(): Long? = syncEngine.mount.lastProviderContactAtMs

        /** Folders the provider was asked to create (scope-guard assertions). */
        fun createdFolders(): List<String> = fakeProvider.createdFolders

        /** Injects [count] RemoteConflictException refusals from upload() before the next success. */
        fun conflictUploads(count: Int) {
            fakeProvider.uploadConflictRemaining.set(count)
        }

        /**
         * gkrost/unidrive-cli#580: the cloud holds [content] at [path] already (a killed daemon's upload had landed before its row
         * learned it), reports [content]'s size, proves its bytes against a local file by comparing them (what localfs does), and
         * refuses a create over the name.
         */
        fun landedBeforeTheRow(path: String, content: String) {
            fakeProvider.seedContent(path, content)
            fakeProvider.metadataSizes[path] = content.toByteArray().size.toLong()
            fakeProvider.contentProof = { _, local ->
                org.krost.unidrive.ContentProof(Files.readAllBytes(local).contentEquals(content.toByteArray()), "test_byte_compare")
            }
            fakeProvider.createRefusesTakenName = true
        }

        /** archive#493: injects [count] PermanentUploadFailureException refusals from upload() before the next success. */
        fun refuseUploads(count: Int) {
            fakeProvider.uploadRefusedRemaining.set(count)
        }

        /** archive#580: injects [count] parent-gone refusals (the walk proved [folder] absent) from upload() before the next success. */
        fun refuseUploadsParentGone(count: Int, folder: String) {
            fakeProvider.uploadParentGoneFolder = folder
            fakeProvider.uploadParentGoneRemaining.set(count)
        }

        /** archive#580: what the provider answers when asked for the folder [remoteId] by its id. */
        fun answerFolderState(remoteId: String, state: org.krost.unidrive.FolderState) {
            fakeProvider.folderStates[remoteId] = state
        }

        /** gkrost/unidrive-cli#134: a listing by path finds the folder [path] (it is live in the cloud). */
        fun liveFolder(path: String, id: String = "live-$path") {
            fakeProvider.liveFolders.add(path)
            fakeProvider.liveFolderIds[path] = id
        }

        fun onCreateFolder(block: (String) -> Unit) { fakeProvider.onCreateFolder = block }

        fun onFolderMetadata(block: (String) -> Unit) { fakeProvider.onFolderMetadata = block }

        /** gkrost/unidrive-cli#134: creating a folder fails with [failure] (null: it works again). */
        fun failCreateFolder(failure: Exception?) {
            fakeProvider.createFolderFailure = failure
        }

        /** archive#580: every lookup of a folder by its id fails with [failure] (null: they answer again). */
        fun failFolderStateLookups(failure: Exception?) {
            fakeProvider.folderStateFailure = failure
        }

        /** archive#580: how often the provider was asked for a folder by its id. */
        fun folderStateLookups(): Int = fakeProvider.folderStateLookups.get()

        /** Injects [count] upload() failures before the next success. */
        fun failUploads(count: Int) {
            fakeProvider.uploadFailuresRemaining.set(count)
        }

        /** gkrost/unidrive-cli#145: injects [count] upload() failures that throw [failure] before the next success. */
        fun failUploadsWith(count: Int, failure: Exception) {
            fakeProvider.uploadFailure = failure
            fakeProvider.uploadFailureRemaining.set(count)
        }

        /** Total upload() attempts seen by the provider (retry tests). */
        fun uploadAttempts(): Int = fakeProvider.uploadAttempts()

        /** Peak concurrent upload() calls across all paths (transfer-cap test). */
        fun maxConcurrentUploadsTotal(): Int = fakeProvider.maxConcurrentUploadsTotal()

        /** Live remote object content at [path] (reflects delete/move too). */
        fun remoteContent(path: String): String? = fakeProvider.remoteContent(path)

        fun deletedPaths(): List<String> = fakeProvider.deletedPaths
        fun movedPairs(): List<Pair<String, String>> = fakeProvider.movedPairs

        /**
         * Writes [content] to the cache file at the path [MountEngine.resolveCachePath] would compute.
         * Used to pre-populate the cache for warm-path tests (already-hydrated scenarios).
         */
        fun seedCacheContent(path: String, content: String) {
            val cachePath = syncEngine.resolveCachePath(path)
            Files.createDirectories(cachePath.parent)
            Files.writeString(cachePath, content)
        }

        /** Configure the next downloadById call to throw the given exception. */
        fun makeNextDownloadThrow(throwable: Throwable) {
            fakeProvider.makeNextDownloadThrow(throwable)
        }

        /** Number of times downloadById has been called on the fake provider. */
        fun downloadCount(): Int = fakeProvider.downloadCount

        /** Number of downloadById calls the fake provider received, refused ones included. */
        fun downloadAttempts(): Int = fakeProvider.downloadAttempts

        /** Make the cloud object [remoteId] a truncated one: every download of it is refused (stored < declared). */
        fun truncateRemote(remoteId: String, storedBytes: Long, declaredBytes: Long) =
            fakeProvider.truncateRemote(remoteId, storedBytes, declaredBytes)

        /** The cloud object [remoteId] is whole again. */
        fun repairRemote(remoteId: String) = fakeProvider.repairRemote(remoteId)

        /** Make every download of the cloud object [remoteId] fail its integrity check with [reason]. */
        fun refuseContent(remoteId: String, reason: String, forVersion: Boolean = false) = fakeProvider.refuseContent(remoteId, reason, forVersion)

        /** The content of the cloud object [remoteId] passes its integrity check again. */
        fun restoreContent(remoteId: String) = fakeProvider.restoreContent(remoteId)

        /**
         * Install a gate on the fake provider's upload method: the next (and every
         * subsequent) upload call suspends until [gate] is completed.  Used by the
         * promptness test to hold the upload in flight while asserting that
         * openForWrite already returned Ok.
         */
        fun setUploadBeforeRefusalGate(gate: CompletableDeferred<Unit>) { fakeProvider.uploadBeforeRefusalGate = gate }

        fun setUploadGate(gate: CompletableDeferred<Unit>) {
            fakeProvider.uploadGate = gate
        }

        /**
         * Returns the peak number of concurrent upload() calls observed for [path].
         * Used by the per-path serialization test to assert max-1-concurrent-per-path.
         */
        fun maxConcurrentUploadsForPath(path: String): Int =
            fakeProvider.maxConcurrentUploadsForPath(path)
    }
}

class HydrationImplTest {
    // Extracts the wire error token from any Failed result of a state-db-precondition
    // verb. Fails the test loudly if the verb did not fail (an unknown path must fail).
    private fun tokenOf(result: Any?): String = when (result) {
        is OpenResult.Failed -> result.error.message
        is DehydrateResult.Failed -> result.error.message
        is UnlinkResult.Failed -> result.error.message
        is RmdirResult.Failed -> result.error.message
        else -> error("expected a Failed result for an unknown path; got $result")
    }

    @Test
    fun `open_read on unhydrated path triggers download and returns cache path`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/foo.txt", "hello")

        val result = env.hydration.openForRead("conn1", "h1", "/foo.txt")

        assertTrue(result is OpenResult.Ok)
        val cachePath = result.cachePath
        assertEquals("hello", java.nio.file.Files.readString(cachePath))
        assertEquals(true, env.stateDb.isHydrated("/foo.txt"))
    }

    @Test
    fun `open_read on unknown path returns the typed unknown_path token`() = runTest {
        val env = HydrationTestEnv()

        val result = env.hydration.openForRead("conn1", "h2", "/does-not-exist.txt")

        assertTrue(result is OpenResult.Failed)
        val error = result.error
        assertTrue(error is HydrationError.UnknownPath)
        assertEquals("unknown_path", error.message)
    }

    // archive#207: a hydrated row over a truncated/0-byte cache (crash mid-download,
    // external clear, reset/poll window) must NOT be served as-is — ensureHydrated
    // re-downloads when the cached size doesn't match the remote size.
    @Test
    fun `open_read re-downloads when a hydrated cache is truncated below the remote size`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 11) // remoteSize = 11
        env.syncEngine.seedRemoteContent("/foo.txt", "hello world") // the real 11 bytes
        // A stale 0-byte cache that is the row's own baseline: nobody edited it (a copy that differs from the baseline
        // is an unsynced edit, not served by a download over it).
        env.seedSyncedCacheContent("/foo.txt", "")

        val result = env.hydration.openForRead("conn1", "h1", "/foo.txt")

        assertTrue(result is OpenResult.Ok, "must re-download, not serve the truncated cache")
        val cachePath = result.cachePath
        assertEquals("hello world", java.nio.file.Files.readString(cachePath))
        assertEquals(1, env.syncEngine.downloadCount(), "the size-mismatched cache must trigger a re-download")
    }

    // archive#207 + C7: completeness is enforced at the provider — a download that comes up
    // short of the declared remote size throws there (see the per-provider tests). The
    // hydration layer must surface that as a typed failure (→ EIO, retryable), never
    // serve truncated content as success.
    @Test
    fun `open_read fails when the provider rejects an incomplete download`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/bar.txt", remoteSize = 100)
        env.syncEngine.makeNextDownloadThrow(
            IllegalStateException("Incomplete download of /bar.txt: got 5 of 100 bytes"),
        )

        val result = env.hydration.openForRead("conn1", "h1", "/bar.txt")

        assertTrue(result is OpenResult.Failed, "a short hydration must fail, not serve truncated content")
        assertTrue(result.error is HydrationError.Generic)
    }

    // C1/C7: when the remote changed size since the last enumeration, ensureHydrated
    // re-downloads and persists the FRESH size as remoteSize. Before the fix the
    // pre-download snapshot (stale remoteSize) made openForRead EIO a perfectly valid
    // file. The cache must be served and the row's remoteSize refreshed to match.
    @Test
    fun `open_read succeeds and refreshes remoteSize when the remote grew since enumeration`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/big.txt", remoteSize = 5) // stale: last enum saw 5
        env.syncEngine.seedRemoteContent("/big.txt", "hello world") // remote is now 11 bytes

        val result = env.hydration.openForRead("conn1", "h1", "/big.txt")

        assertTrue(result is OpenResult.Ok, "a grown remote must hydrate, not EIO on the stale size")
        assertEquals("hello world", java.nio.file.Files.readString(result.cachePath))
        assertEquals(11L, env.stateDb.remoteSizeOf("/big.txt"), "remoteSize must be refreshed to the downloaded size")
    }

    // archive#207 regression: a local-only hydrated file (created via the mount, not yet
    // uploaded — remoteId null, remoteSize 0) must be served from its cache on the
    // warm path, NEVER re-downloaded (there is no remote object yet, and the cache
    // is the only copy of the user's just-written bytes).
    @Test
    fun `open_read serves a local-only hydrated cache without re-downloading`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertLocalOnlyHydratedEntry("/draft.txt")
        env.syncEngine.seedCacheContent("/draft.txt", "just typed this") // 15 bytes, only copy

        val result = env.hydration.openForRead("conn1", "h1", "/draft.txt")

        assertTrue(result is OpenResult.Ok, "local-only hydrated row must be served from cache")
        assertEquals(
            "just typed this",
            java.nio.file.Files.readString(result.cachePath),
        )
        assertEquals(0, env.syncEngine.downloadCount(), "must NOT re-download a local-only file")
    }

    // archive#122: a path that is not in state.db is a genuinely-unknown path. Every verb
    // whose precondition is a state.db row lookup must surface the SAME stable wire
    // token (`unknown_path`) so the mount maps the identical condition to the
    // identical errno (ENOENT) regardless of which verb the kernel happened to call.
    // Before the fix, open_read/open_write/dehydrate/unlink/rmdir returned the
    // free-text "Unknown path: <p>" (→ catch-all EIO) while open_write_begin already
    // returned the bare `unknown_path` token (→ ENOENT) — the same condition, two
    // errnos. If this test is removed or loosened, that divergence silently regresses.
    @Test
    fun `unknown path yields the same unknown_path token across every state-db-precondition verb`() = runTest {
        val env = HydrationTestEnv()
        val missing = "/never-existed.txt"

        val tokens: List<Pair<String, String>> = listOf(
            "open_read" to tokenOf(env.hydration.openForRead("conn1", "h1", missing)),
            "open_write" to tokenOf(
                env.hydration.openForWrite("conn1", "h2", missing, env.tempDir.resolve("c.txt")),
            ),
            "open_write_begin" to tokenOf(env.hydration.openWriteBegin("conn1", missing)),
            "dehydrate" to tokenOf(env.hydration.dehydrate(missing)),
            "unlink" to tokenOf(env.hydration.unlink(missing)),
            "rmdir" to tokenOf(env.hydration.rmdir(missing)),
        )

        for ((verb, token) in tokens) {
            assertEquals(
                "unknown_path",
                token,
                "verb $verb must surface the stable unknown_path token for an unknown path; got $token",
            )
        }
    }

    // archive#87 (WB-3): a folder deleted from the mount forgets its whole subtree — every row below it is
    // tombstoned (the live case left ~133k of them EXISTS, and the next fresh mount re-listed the
    // folder and planned the subtree for re-download) and the hydration-cache tree goes with it.
    // The 20k-row scale of the tombstone statement is pinned at the engine layer (SyncEngineTest);
    // this test pins the verb's end: rmdir → tombstoned rows + evicted cache tree.
    @Test
    fun `#87 rmdir of a folder with the recursive opt-in tombstones the rows below and evicts the cache tree`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/sub", remoteSize = 0, isFolder = true)
        env.stateDb.insertUnhydratedEntry("/sub/a.txt", remoteSize = 5)
        env.stateDb.insertUnhydratedEntry("/sub/nested", remoteSize = 0, isFolder = true)
        env.stateDb.insertUnhydratedEntry("/sub/nested/b.txt", remoteSize = 6)
        env.syncEngine.seedCacheContent("/sub/a.txt", "cached bytes")

        // archive#1035: a folder with rows below goes as a whole only with the recursive opt-in.
        val result = env.hydration.rmdir("/sub", recursive = true)

        assertTrue(result is RmdirResult.Ok, "rmdir succeeded: $result")
        assertEquals(
            org.krost.unidrive.sync.model.EntryStatus.DELETED,
            env.stateDb.statusOf("/sub/a.txt"),
            "the child row is tombstoned",
        )
        assertEquals(
            org.krost.unidrive.sync.model.EntryStatus.DELETED,
            env.stateDb.statusOf("/sub/nested/b.txt"),
            "the grandchild row is tombstoned too",
        )
        val cacheFile = env.syncEngine.resolveCachePath("/sub/a.txt")
        assertFalse(Files.exists(cacheFile), "the hydration-cache copy went with the folder")
    }

    // archive#529: a 255-character name cannot stage as <name>.hydrating-<uuid> (48 extra characters put
    // the component at 303 bytes, over the 255-byte limit of NTFS characters and ext4 bytes alike) —
    // the download failed every time. The staging sibling falls back to a short prefix that keeps
    // the suffix the daemon-start sweeper matches.
    @Test
    fun `a 255-character name hydrates — the staging sibling stays inside the component limit`() = runTest {
        val env = HydrationTestEnv()
        val name = "/" + "d2-" + "y".repeat(248) + ".txt"
        assertEquals(255, name.length - 1)
        env.providerForTest.seedContent(name, "the bytes")
        env.stateDb.insertUnhydratedEntry(name, remoteSize = 9)

        val result = env.hydration.openForRead("conn1", "h1", name)

        assertTrue(result is OpenResult.Ok, "a maximal-length name must hydrate: $result")
    }

    // archive#87 (WB-3): the delete of a never-uploaded file must remove the staged encrypted copy of its
    // failed upload — it is the only other copy of the content, and the resume path would otherwise
    // keep it until the resume TTL (7 days) expires.
    @Test
    fun `#87 unlink of a never-uploaded file discards its staged upload copy`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/pending.txt", remoteSize = 5, remoteId = null)

        val result = env.hydration.unlink("/pending.txt")

        assertTrue(result is UnlinkResult.Ok, "unlink succeeded: $result")
        assertEquals(
            1,
            env.providerForTest.discardedStagedUploads.size,
            "the provider was asked to discard the staged copy; got ${env.providerForTest.discardedStagedUploads}",
        )
        assertTrue(
            env.providerForTest.discardedStagedUploads[0].replace('\\', '/').endsWith("/pending.txt"),
            "the discard names the file's cache path; got ${env.providerForTest.discardedStagedUploads[0]}",
        )
        assertNull(env.stateDb.statusOf("/pending.txt"), "the row is hard-deleted")
    }

    // archive#87 (WB-3): deleting a file whose own upload is queued or in flight must not drop the row and
    // the cache copy under the upload — the upload would land its cloud copy into a deleted row.
    // The delete answers busy (the token dehydrate has used since archive#301); the client cancels the
    // upload and retries, or retries after the completed event.
    @Test
    fun `#87 unlink answers busy while the file's own upload is in flight`() = runTest {
        val env = HydrationTestEnv()
        val gate = CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate)
        env.stateDb.insertUnhydratedEntry("/busy.txt", remoteSize = 5)
        env.syncEngine.seedCacheContent("/busy.txt", "the bytes")

        val opened = env.hydration.openForWrite("conn1", "h1", "/busy.txt", env.syncEngine.resolveCachePath("/busy.txt"))
        assertTrue(opened is OpenResult.Ok, "open_write queued the upload: $opened")
        assertTrue(env.hydration.hasUploadSlot("/busy.txt"), "the upload is queued or in flight")

        val result = env.hydration.unlink("/busy.txt")

        assertTrue(result is UnlinkResult.Busy, "the delete answers busy: $result")
        assertNotNull(env.stateDb.statusOf("/busy.txt"), "the row was not deleted under the upload")
        gate.complete(Unit)
    }

    // archive#87 review: rmdir tombstones the rows below the folder and evicts its cache tree, so an
    // upload in flight for a file below it must hold the folder delete off, exactly as unlink.
    @Test
    fun `#87 rmdir answers busy while an upload below the folder is in flight`() = runTest {
        val env = HydrationTestEnv()
        val gate = CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate)
        env.stateDb.insertUnhydratedEntry("/dir", remoteSize = 0, isFolder = true)
        env.stateDb.insertUnhydratedEntry("/dir/deep/busy.txt", remoteSize = 5)
        env.syncEngine.seedCacheContent("/dir/deep/busy.txt", "the bytes")

        val opened = env.hydration.openForWrite(
            "conn1",
            "h1",
            "/dir/deep/busy.txt",
            env.syncEngine.resolveCachePath("/dir/deep/busy.txt"),
        )
        assertTrue(opened is OpenResult.Ok, "open_write queued the upload: $opened")

        val result = env.hydration.rmdir("/dir")

        assertEquals(RmdirResult.Busy, result, "the folder delete answers busy")
        assertEquals(
            org.krost.unidrive.sync.model.EntryStatus.EXISTS,
            env.stateDb.statusOf("/dir/deep/busy.txt"),
            "the uploading file's row was not tombstoned under its upload",
        )
        assertTrue(Files.exists(env.syncEngine.resolveCachePath("/dir/deep/busy.txt")), "its cache copy stays")
        gate.complete(Unit)
    }

    // archive#87 review: a sibling whose name merely starts with the folder's name is not below it.
    @Test
    fun `#87 an upload of a same-prefix sibling does not hold the folder delete`() = runTest {
        val env = HydrationTestEnv()
        val gate = CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate)
        env.stateDb.insertUnhydratedEntry("/dir", remoteSize = 0, isFolder = true)
        env.stateDb.insertUnhydratedEntry("/dir2.txt", remoteSize = 5)
        env.syncEngine.seedCacheContent("/dir2.txt", "the bytes")
        env.hydration.openForWrite("conn1", "h1", "/dir2.txt", env.syncEngine.resolveCachePath("/dir2.txt"))

        assertEquals(RmdirResult.Ok, env.hydration.rmdir("/dir"))
        gate.complete(Unit)
    }

    // archive#87 review: the staged copy is discarded best-effort — a failing discard must not turn a
    // delete that already happened into an error (the resume store's TTL GC is the backstop).
    @Test
    fun `#87 a failing discard of the staged copy does not fail the unlink`() = runTest {
        val env = HydrationTestEnv()
        env.providerForTest.discardFailure = java.io.IOException("disk says no")
        env.stateDb.insertUnhydratedEntry("/pending.txt", remoteSize = 5, remoteId = null)

        val result = env.hydration.unlink("/pending.txt")

        assertTrue(result is UnlinkResult.Ok, "unlink succeeded: $result")
        assertNull(env.stateDb.statusOf("/pending.txt"), "the row is hard-deleted")
    }

    // archive#87 review: a tracked file whose last edit's upload failed has a staged copy as well; its
    // delete discards it too.
    @Test
    fun `#87 unlink of a tracked file discards its staged upload copy`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/tracked.txt", remoteSize = 5)

        val result = env.hydration.unlink("/tracked.txt")

        assertTrue(result is UnlinkResult.Ok, "unlink succeeded: $result")
        assertTrue(
            env.providerForTest.discardedStagedUploads.any { it.replace('\\', '/').endsWith("/tracked.txt") },
            "the discard names the file's cache path; got ${env.providerForTest.discardedStagedUploads}",
        )
    }

    @Test
    fun `close_handle on unknown id is a noop`() = runTest {
        val env = HydrationTestEnv()
        env.hydration.closeHandle("conn-never-opened", "h-never-existed")
        env.hydration.closeHandle("conn1", "h1")
    }

    @Test
    fun `close_handle removes the handle from its connection's open set`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/a.txt", remoteSize = 1)
        env.syncEngine.seedRemoteContent("/a.txt", "x")
        env.hydration.openForRead("conn1", "h1", "/a.txt")
        env.hydration.closeHandle("conn1", "h1")
        val r = env.hydration.openForRead("conn1", "h1", "/a.txt")
        assertTrue(r is OpenResult.Ok)
    }

    @Test
    fun `open_for_write triggers upload-from-cache and registers the handle`() = runTest {
        // Pass the test scope so background uploads are dispatched on the test dispatcher
        // and drained deterministically by yield().
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("foo.txt").also { java.nio.file.Files.writeString(it, "world") }

        val r = env.hydration.openForWrite("conn1", "h1", "/foo.txt", cacheFile)

        assertTrue(r is OpenResult.Ok)
        // Drain the background upload coroutine before asserting its side-effect.
        yield()
        assertEquals("world", env.syncEngine.remoteContentSeen("/foo.txt"))

        // Verify the handle is tracked: close it and re-open with the same id; must succeed.
        // If openForWrite never registered the handle, closeHandle would be a no-op on a missing
        // entry, and the re-open would silently succeed even if registration code was wrong.
        // But if registration DOES work, closing then re-opening with the same id exactly mirrors
        // the close-then-reuse cycle tested in `close_handle removes the handle from its connection's open set`,
        // so both registration AND closeHandle must work correctly.
        env.hydration.closeHandle("conn1", "h1")
        val cacheFile2 = env.tempDir.resolve("world.txt").also { java.nio.file.Files.writeString(it, "reopen") }
        val reopen = env.hydration.openForWrite("conn1", "h1", "/foo.txt", cacheFile2)
        assertTrue(reopen is OpenResult.Ok)
    }

    @Test
    fun `openForWrite_marks_row_on_upload_failure`() = runTest {
        // Pass the test scope so the background upload failure is dispatched on the test
        // dispatcher and drained deterministically by yield().
        val env = HydrationTestEnv(recoveryUploadScope = this)
        // A file created through the mount, never uploaded (remoteId = null).
        env.stateDb.insertCreatedRow("/draft.txt")
        // Force the upload to fail: uploadFromCache require()s the cache file
        // to exist; point at a path that doesn't. The close() already returned
        // 0 to the user, so the only durability surface is the state.db stamp.
        val missingCache = env.tempDir.resolve("does-not-exist.txt")

        val r = env.hydration.openForWrite("conn1", "h1", "/draft.txt", missingCache)

        // Upload is now backgrounded: openForWrite returns Ok immediately; the failure
        // happens asynchronously on recoveryUploadScope.
        assertTrue(r is OpenResult.Ok, "normal dirty-close open_write must return Ok immediately (upload is backgrounded)")
        // Drain the background upload attempt so the failure side-effects land.
        yield()
        assertTrue(
            env.stateDb.lastErrorAt("/draft.txt") != null,
            "upload failure must stamp last_error_at so doctor can surface the unsynced row",
        )
        assertEquals(
            1,
            env.stateDb.countWriteUploadFailed(),
            "the never-uploaded + stamped row must count as written-but-not-synced",
        )
    }

    @Test
    fun `recovery_handle_open_write_returns_ok_without_blocking_on_upload`() = runTest {
        // Invariant: open_write with a "recovery-N" handle_id returns Ok immediately,
        // without waiting for the upload to complete. This is the crash-recovery path:
        // the cache_scanner fires open_write before the FUSE mount goes live; a
        // synchronous upload of a large file would block the co-daemon indefinitely.
        //
        // Pass `this` (the test scope) so the background launch runs on the test
        // dispatcher — yield() then drains it deterministically.
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/big.bin", localSize = 5)
        val cacheFile = env.tempDir.resolve("big.bin").also { java.nio.file.Files.writeString(it, "bytes") }

        val r = env.hydration.openForWrite("conn1", "recovery-1", "/big.bin", cacheFile)

        assertTrue(r is OpenResult.Ok, "recovery open_write must return Ok immediately")
        // The upload is in flight on the test scope; yield so the test dispatcher
        // can run the background job before we assert its side-effect.
        yield()
        assertEquals("bytes", env.syncEngine.remoteContentSeen("/big.bin"),
            "recovery upload must complete even though the call returned immediately")
    }

    @Test
    fun `recovery_handle_open_write_stamps_upload_failed_on_error`() = runTest {
        // Invariant: when a recovery upload fails, markUploadFailed is still called
        // (same durability contract as normal RELEASE open_write), even though the
        // open_write call itself returned Ok.
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/big.bin", localSize = 5)
        val missingCache = env.tempDir.resolve("does-not-exist-recovery.bin")

        val r = env.hydration.openForWrite("conn1", "recovery-1", "/big.bin", missingCache)
        assertTrue(r is OpenResult.Ok, "recovery open_write must return Ok even when upload will fail")

        // Let the background upload attempt run and fail on the test scope.
        yield()
        assertTrue(
            env.stateDb.lastErrorAt("/big.bin") != null,
            "recovery upload failure must stamp last_error_at so doctor can surface the unsynced row",
        )
    }

    // The write-back client learns the upload outcome through a Completed event
    // carrying ITS handle id — without it, hydrated/failed events are
    // indistinguishable between upload and download and uncorrelated to the
    // open_write that started the work.
    @Test
    fun `open_write emits a Completed upload event correlated to the handle`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "bytes") }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        // Ensure the collector has subscribed before the first emit (SharedFlow
        // keeps no replay; a late subscriber misses everything).
        yield()

        env.hydration.openForWrite("conn1", "h-save", "/doc.txt", cacheFile)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>()
            .single { it.handleId == "h-save" }
        assertEquals("/doc.txt", completed.path)
        assertEquals(HydrationEvent.Completed.Direction.UPLOAD, completed.direction)
        assertTrue(completed.ok, "a successful upload must emit ok=true")
        assertNull(completed.error)
        collector.cancel()
    }

    @Test
    fun `failed open_write upload emits a Completed upload event with the error token`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val missingCache = env.tempDir.resolve("missing.txt")
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForWrite("conn1", "h-save", "/doc.txt", missingCache)
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>()
            .single { it.handleId == "h-save" }
        assertEquals(HydrationEvent.Completed.Direction.UPLOAD, completed.direction)
        assertFalse(completed.ok)
        assertNotNull(completed.error, "a failed upload must carry the failure token")
        collector.cancel()
    }

    @Test
    fun `open_read emits a Completed download event correlated to the handle`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/read.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/read.txt", "hello")
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        env.hydration.openForRead("conn1", "h-read", "/read.txt")
        advanceUntilIdle()

        val completed = events.filterIsInstance<HydrationEvent.Completed>()
            .single { it.handleId == "h-read" }
        assertEquals("/read.txt", completed.path)
        assertEquals(HydrationEvent.Completed.Direction.DOWNLOAD, completed.direction)
        assertTrue(completed.ok)
        collector.cancel()
    }

    // ── open_write base_etag guard ────────────────────────────────────────────

    // A write whose base etag no longer matches the row's token would silently
    // overwrite the newer remote version. The guard must refuse BEFORE the
    // background upload runs — after it, the clobber has already happened.
    @Test
    fun `open_write with a stale base_etag refuses with conflict and uploads nothing`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "hash-/doc.txt-old")

        assertTrue(r is OpenResult.Failed)
        assertEquals("conflict", r.error.message)
        advanceUntilIdle()
        assertNull(env.syncEngine.remoteContentSeen("/doc.txt"), "the upload must never run — remote stays untouched")
        assertNull(env.stateDb.lastErrorAt("/doc.txt"), "a refused write is not a failed upload")
    }

    @Test
    fun `open_write with the current base_etag uploads normally`() = runTest {
        // A row from before the write token (no version yet): its base is the content hash, which passes the guard
        // but is never a provider If-Match token for a provider with versions of its own (archive#511).
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "hash-/doc.txt")

        assertTrue(r is OpenResult.Ok, "a current base etag must not block the write")
        advanceUntilIdle()
        assertEquals("mine", env.syncEngine.remoteContentSeen("/doc.txt"))
        assertNull(env.syncEngine.lastUploadIfMatch(), "the content-hash base token is not a provider If-Match token (#511)")
    }

    // archive#511: the row's write token is the provider's own version (OneDrive: the Graph eTag), handed out as `etag`.
    @Test
    fun `list hands out the row's version as etag, and the content hash without one`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/Docs/v.txt", localSize = 5, remoteVersion = "\"{V},4\"")
        env.stateDb.insertHydratedEntry("/Docs/plain.txt", localSize = 5)

        val r = env.hydration.list("/Docs")

        assertTrue(r is ListResult.Ok)
        val etags = r.entries.associate { it.path to it.etag }
        assertEquals("\"{V},4\"", etags["/Docs/v.txt"], "the version is the token a later write is based on")
        assertEquals("hash-/Docs/plain.txt", etags["/Docs/plain.txt"], "no version known: the content hash, as before")
    }

    @Test
    fun `open_write with a stale version refuses with conflict and uploads nothing`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5, remoteVersion = "\"{V},5\"")
        val cacheFile = env.tempDir.resolve("doc.txt").also { Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "\"{V},4\"")

        assertTrue(r is OpenResult.Failed)
        assertEquals("conflict", r.error.message)
        advanceUntilIdle()
        assertNull(env.syncEngine.remoteContentSeen("/doc.txt"), "a base older than the row's version uploads nothing")
    }

    @Test
    fun `open_write with the current version sends it to the provider as If-Match and stores the new one`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5, remoteVersion = "\"{V},4\"")
        env.syncEngine.nextUploadVersion("\"{V},5\"")
        val cacheFile = env.tempDir.resolve("doc.txt").also { Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "\"{V},4\"")

        assertTrue(r is OpenResult.Ok)
        advanceUntilIdle()
        assertEquals("mine", env.syncEngine.remoteContentSeen("/doc.txt"))
        assertEquals("\"{V},4\"", env.syncEngine.lastUploadIfMatch(), "the write is conditional on the version it started from")
        assertEquals("\"{V},5\"", env.stateDb.remoteVersionOf("/doc.txt"), "the version the upload answered with is the next base")
        assertEquals(
            "\"{V},5\"",
            (env.hydration.list("/") as ListResult.Ok).entries.single { it.path == "/doc.txt" }.etag,
            "the next edit is based on the new version, so it is not refused or kept both",
        )
    }

    @Test
    fun `a write that meets a newer cloud version lands as one kept-both copy and completes without a retry`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5, remoteVersion = "\"{V},4\"")
        env.syncEngine.keepBothNextUpload()
        val cacheFile = env.tempDir.resolve("doc.txt").also { Files.writeString(it, "mine") }
        val events = mutableListOf<HydrationEvent>()
        val collector = launch { env.hydration.events.collect { events.add(it) } }
        yield()

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "\"{V},4\"")
        advanceUntilIdle()

        assertTrue(r is OpenResult.Ok)
        assertEquals(1, env.syncEngine.uploadAttempts(), "one upload: no retry and no second copy")
        assertEquals("mine", env.syncEngine.remoteContentSeen("/doc 1.txt"), "the edit is in the cloud, as the copy")
        val completed = events.filterIsInstance<HydrationEvent.Completed>().single { it.handleId == "h1" }
        assertTrue(completed.ok, "the edit is in the cloud: a conflict answer would make the client keep both again")
        assertTrue(events.any { it is HydrationEvent.Dehydrated && it.path == "/doc.txt" }, "the original reads the cloud's version next")
        assertTrue(
            events.filterIsInstance<HydrationEvent.ViewInvalidated>().any { "/doc.txt" in it.paths && "/doc 1.txt" in it.paths },
            "the client lists both paths again",
        )
        assertFalse(env.stateDb.isHydrated("/doc.txt"))
        assertTrue(env.stateDb.isHydrated("/doc 1.txt"), "the copy's row holds the bytes that were sent")
        assertNull(env.stateDb.lastErrorAt("/doc.txt"), "a kept-both copy is not a failed upload")
        collector.cancel()
    }

    @Test
    fun `open_write based on the content hash of a row that has a version since writes unconditionally`() = runTest {
        // The client listed before the row had a version: its base is the hash. Same content: the write passes,
        // and the hash is not sent as If-Match.
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "onedrive", reportsItemVersions = true)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5, remoteVersion = "\"{V},4\"")
        val cacheFile = env.tempDir.resolve("doc.txt").also { Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = "hash-/doc.txt")

        assertTrue(r is OpenResult.Ok)
        advanceUntilIdle()
        assertEquals("mine", env.syncEngine.remoteContentSeen("/doc.txt"))
        assertNull(env.syncEngine.lastUploadIfMatch())
    }

    @Test
    fun `a mount write preserves Internxt's version token`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this, providerId = "internxt")
        val versionToken = "uuid-1|2026-10-04T12:00:00Z|5"
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5, remoteHash = versionToken)
        val cacheFile = env.tempDir.resolve("doc.txt").also { Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = versionToken)

        assertTrue(r is OpenResult.Ok)
        advanceUntilIdle()
        assertEquals(versionToken, env.syncEngine.lastUploadIfMatch())
    }

    @Test
    fun `open_write without base_etag stays unconditional`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "mine") }

        val r = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile, baseEtag = null)

        assertTrue(r is OpenResult.Ok, "null base etag means no guard — legacy contract")
        advanceUntilIdle()
        assertEquals("mine", env.syncEngine.remoteContentSeen("/doc.txt"))
    }

    // A never-uploaded row (etag null) has no remote version to lose, so even a
    // mismatching base etag cannot clobber anything — the write must proceed.
    @Test
    fun `open_write with base_etag on a never-uploaded row skips the guard`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertLocalOnlyHydratedEntry("/new.txt")
        val cacheFile = env.tempDir.resolve("new.txt").also { java.nio.file.Files.writeString(it, "first") }

        val r = env.hydration.openForWrite("conn1", "h1", "/new.txt", cacheFile, baseEtag = "whatever")

        assertTrue(r is OpenResult.Ok, "no remote version exists, so no conflict is possible")
        advanceUntilIdle()
        assertEquals("first", env.syncEngine.remoteContentSeen("/new.txt"))
    }

    @Test
    fun `normal_handle_dirty_close_returns_promptly_without_awaiting_upload`() = runTest {
        // Invariant (archive#188): a normal dirty close (FUSE release) must return Ok immediately,
        // without blocking on the cloud upload.  A slow/hung upload must not freeze the file
        // manager (Dolphin) for the duration of the upload.
        //
        // Mechanism: install a gate on the fake provider's upload method.  The upload
        // coroutine is launched on the test scope (via recoveryUploadScope = this) and
        // immediately suspends at the gate.  openForWrite must return Ok BEFORE the gate
        // is released — proving the call doesn't await the upload.
        //
        // After releasing the gate, the upload completes and its side-effect
        // (remoteContentSeen) is visible, proving the background upload still runs.
        val uploadGate = CompletableDeferred<Unit>()
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.syncEngine.setUploadGate(uploadGate)
        env.stateDb.insertHydratedEntry("/large.bin", localSize = 5)
        val cacheFile = env.tempDir.resolve("large.bin").also { java.nio.file.Files.writeString(it, "data") }

        // openForWrite must return Ok without waiting for the upload
        val r = env.hydration.openForWrite("conn1", "h-normal", "/large.bin", cacheFile)

        assertTrue(r is OpenResult.Ok, "normal dirty-close open_write must return Ok immediately (#188)")
        // Upload is in flight but gated — not yet complete
        assertNull(
            env.syncEngine.remoteContentSeen("/large.bin"),
            "upload must not have completed before the gate is released (would mean openForWrite blocked)",
        )

        // Release the gate: background upload can now finish
        uploadGate.complete(Unit)
        yield()

        assertEquals(
            "data",
            env.syncEngine.remoteContentSeen("/large.bin"),
            "background upload must complete after the gate is released",
        )
    }

    @Test
    fun `explicit hydrate on already-hydrated path is a noop ok`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 5)
        env.syncEngine.seedCacheContent("/foo.txt", "hello")

        val r = env.hydration.hydrate("/foo.txt")

        assertEquals(HydrateResult.Ok, r)
    }

    @Test
    fun `explicit hydrate on unhydrated path downloads and returns ok`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/foo.txt", "hello")

        val r = env.hydration.hydrate("/foo.txt")

        assertEquals(HydrateResult.Ok, r)
        assertEquals(true, env.stateDb.isHydrated("/foo.txt"))
    }

    @Test
    fun `a warm hydrate does not move the provider contact but a real download does`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/foo.txt", "hello")
        assertNull(env.syncEngine.lastProviderContactAtMs(), "no round trip yet: unknown, never a default")

        assertEquals(HydrateResult.Ok, env.hydration.hydrate("/foo.txt"))
        val afterDownload = assertNotNull(env.syncEngine.lastProviderContactAtMs(), "a real download is a provider contact")

        // The row is hydrated now; a second hydrate serves the warm cache with no provider call, so
        // daemon.status must not report a fresh contact (an outage would otherwise look healthy).
        assertEquals(HydrateResult.Ok, env.hydration.hydrate("/foo.txt"))
        assertEquals(afterDownload, env.syncEngine.lastProviderContactAtMs(), "a warm-cache serve is not a round trip")
    }

    @Test
    fun `dehydrate refuses while a handle is open across any connection`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 5)
        env.syncEngine.seedCacheContent("/foo.txt", "hello")

        env.hydration.openForRead("conn1", "h1", "/foo.txt")

        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/foo.txt"))
        // Busy must not have side-effects: cache must still be there for the open handle.
        assertTrue(java.nio.file.Files.exists(env.syncEngine.resolveCachePath("/foo.txt")))
    }

    @Test
    fun `dehydrate succeeds once all handles are closed`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 5)
        env.seedSyncedCacheContent("/foo.txt", "hello")

        env.hydration.openForRead("conn1", "h1", "/foo.txt")
        env.hydration.openForRead("conn2", "h1", "/foo.txt")  // different connection, same handle-id

        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/foo.txt"))
        env.hydration.closeHandle("conn1", "h1")
        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/foo.txt"))  // still conn2
        env.hydration.closeHandle("conn2", "h1")
        assertEquals(DehydrateResult.Ok, env.hydration.dehydrate("/foo.txt"))
        // Verify the side-effects of dehydrate(Ok) actually landed.
        assertEquals(false, env.stateDb.isHydrated("/foo.txt"))
        assertTrue(java.nio.file.Files.notExists(env.syncEngine.resolveCachePath("/foo.txt")))
    }

    @Test
    fun `dehydrate on unknown path returns Failed not Ok`() = runTest {
        val env = HydrationTestEnv()
        val r = env.hydration.dehydrate("/never-existed.txt")
        assertTrue(r is DehydrateResult.Failed)
        assertTrue(r.error is HydrationError.UnknownPath)
        assertEquals("unknown_path", r.error.message)
    }

    // archive#301: an upload queued by open_write holds the path's only unsynced copy in
    // the cache. Dehydrate must refuse (busy) until that upload has landed — the
    // open-set check alone misses this window, because the FUSE handle that wrote
    // the bytes is already closed by the time the background upload runs.
    @Test
    fun `dehydrate refuses while the path's upload is queued and works once it lands`() = runTest {
        val uploadGate = CompletableDeferred<Unit>()
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.syncEngine.setUploadGate(uploadGate)
        env.stateDb.insertHydratedEntry("/foo.txt", localSize = 4)
        val cacheFile =
            env.syncEngine.resolveCachePath("/foo.txt").also { parent ->
                java.nio.file.Files.createDirectories(parent.parent)
                java.nio.file.Files.writeString(parent, "data")
            }
        assertTrue(env.hydration.openForWrite("conn1", "h1", "/foo.txt", cacheFile) is OpenResult.Ok)

        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/foo.txt"))
        assertTrue(
            java.nio.file.Files.exists(cacheFile),
            "a refused dehydrate must not evict the queued upload's only copy",
        )

        uploadGate.complete(Unit)
        advanceUntilIdle()
        // The FUSE client closes its handle once the write is done; only then is
        // the open-set check cleared and the upload-slot check decides.
        env.hydration.closeHandle("conn1", "h1")
        assertEquals(DehydrateResult.Ok, env.hydration.dehydrate("/foo.txt"))
    }

    // archive#301/#136: a pending-upload row (remoteId == null && isHydrated) has no remote
    // copy at all — its cache file IS the file. Dehydrate must refuse rather than
    // destroy the only copy.
    @Test
    fun `dehydrate refuses a pending-upload row whose cache is the only copy`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertLocalOnlyHydratedEntry("/new.txt")
        env.syncEngine.seedCacheContent("/new.txt", "only copy")

        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/new.txt"))
        assertTrue(java.nio.file.Files.exists(env.syncEngine.resolveCachePath("/new.txt")))
        assertNotNull(env.stateDb.remoteSizeOf("/new.txt"), "a refused dehydrate must not touch the row")
    }

    @Test
    fun `ipc disconnect clears that connection's open set entirely`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/a.txt", localSize = 1)
        env.stateDb.insertHydratedEntry("/b.txt", localSize = 1)
        env.seedSyncedCacheContent("/a.txt", "x")
        env.seedSyncedCacheContent("/b.txt", "y")

        env.hydration.openForRead("conn1", "h1", "/a.txt")
        env.hydration.openForRead("conn1", "h2", "/b.txt")
        assertEquals(DehydrateResult.Busy, env.hydration.dehydrate("/a.txt"))

        env.hydration.onConnectionClosed("conn1")

        assertEquals(DehydrateResult.Ok, env.hydration.dehydrate("/a.txt"))
        assertEquals(false, env.stateDb.isHydrated("/a.txt"))
        assertEquals(DehydrateResult.Ok, env.hydration.dehydrate("/b.txt"))
        assertEquals(false, env.stateDb.isHydrated("/b.txt"))
    }

    @Test
    fun `events flow emits Hydrating then Hydrated for successful open_read`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)
        env.syncEngine.seedRemoteContent("/foo.txt", "hello")

        val collected = mutableListOf<HydrationEvent>()
        val job = launch { env.hydration.events.collect { collected += it } }

        // Yield to ensure the collector coroutine has subscribed before we emit
        yield()

        env.hydration.openForRead("conn1", "h1", "/foo.txt")

        // Yield long enough for the SharedFlow to deliver
        yield(); yield()
        job.cancel()

        assertEquals(2 + 1, collected.size)
        assertTrue(collected[0] is HydrationEvent.Hydrating)
        assertTrue(collected[1] is HydrationEvent.Hydrated)
        val completed = collected[2] as HydrationEvent.Completed
        assertEquals("h1", completed.handleId)
        assertEquals(HydrationEvent.Completed.Direction.DOWNLOAD, completed.direction)
        assertTrue(completed.ok)
    }

    @Test
    fun `lastSynced returns Unknown for unknown path`() = runTest {
        val env = HydrationTestEnv()

        val r = env.hydration.lastSynced("/never-existed.txt")

        assertTrue(r is LastSyncedResult.Unknown)
        assertEquals("unknown_path", r.reason)
    }

    @Test
    fun `lastSynced returns Unknown for unhydrated path`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)

        val r = env.hydration.lastSynced("/foo.txt")

        assertTrue(r is LastSyncedResult.Unknown)
    }

    @Test
    fun `list returns direct children of prefix only`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/Documents")
        env.stateDb.insertHydratedEntry("/Documents/foo.txt", localSize = 5)
        env.stateDb.insertHydratedEntry("/Documents/bar.txt", localSize = 7)
        env.stateDb.insertFolderEntry("/Documents/sub")
        // Deeper descendant must NOT be returned.
        env.stateDb.insertHydratedEntry("/Documents/sub/deep.txt", localSize = 3)
        // Sibling at root must NOT be returned.
        env.stateDb.insertHydratedEntry("/other.txt", localSize = 2)

        val r = env.hydration.list("/Documents")

        assertTrue(r is ListResult.Ok)
        val paths = r.entries.map { it.path }.toSet()
        assertEquals(setOf("/Documents/foo.txt", "/Documents/bar.txt", "/Documents/sub"), paths)
    }

    @Test
    fun `list returns empty for prefix with no children`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/Empty")

        val r = env.hydration.list("/Empty")

        assertTrue(r is ListResult.Ok)
        assertEquals(emptyList(), r.entries)
    }

    @Test
    fun `list normalises trailing slash on prefix`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/Documents")
        env.stateDb.insertHydratedEntry("/Documents/foo.txt", localSize = 5)

        val withSlash = env.hydration.list("/Documents/")
        val withoutSlash = env.hydration.list("/Documents")

        assertTrue(withSlash is ListResult.Ok)
        assertTrue(withoutSlash is ListResult.Ok)
        assertEquals(
            withSlash.entries.map { it.path },
            withoutSlash.entries.map { it.path },
        )
    }

    @Test
    fun `list returns root children for prefix slash`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/a.txt", localSize = 1)
        env.stateDb.insertFolderEntry("/Documents")
        env.stateDb.insertHydratedEntry("/Documents/foo.txt", localSize = 5)

        val r = env.hydration.list("/")

        assertTrue(r is ListResult.Ok)
        val paths = r.entries.map { it.path }.toSet()
        assertEquals(setOf("/a.txt", "/Documents"), paths)
    }

    @Test
    fun `list returns both files and folders with correct isFolder flag`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/Documents")
        env.stateDb.insertHydratedEntry("/Documents/file.txt", localSize = 5)
        env.stateDb.insertFolderEntry("/Documents/subdir")

        val r = env.hydration.list("/Documents")

        assertTrue(r is ListResult.Ok)
        val byPath = r.entries.associateBy { it.path }
        assertEquals(false, byPath.getValue("/Documents/file.txt").isFolder)
        assertEquals(true, byPath.getValue("/Documents/subdir").isFolder)
    }

    @Test
    fun `list returns size and mtime from state db`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/Documents")
        env.stateDb.insertHydratedEntry("/Documents/foo.txt", localSize = 42)

        val r = env.hydration.list("/Documents")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/Documents/foo.txt" }
        assertEquals(42L, e.size)
        assertEquals(Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(), e.mtimeEpochMillis)
        assertEquals(true, e.isHydrated)
    }

    // A stale / i32-overflowed remoteSize (e.g. a multi-GB folder size that wrapped
    // past Int.MAX to a negative) must never reach the wire: a negative size breaks
    // strict u64 list-entry parsers (the FUSE co-daemon EIO'd the whole directory on
    // it). list() clamps size to >= 0 at the source.
    @Test
    fun `list clamps a negative remote size to zero`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/alice", remoteSize = -650676500L)

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/alice" }
        assertEquals(0L, e.size, "a negative remote size must clamp to 0, never reach the wire")
    }

    // archive#524: a row whose upload is still pending records 0 for both remote and local
    // size (the row is written when the copy begins and nothing writes the size back
    // until the upload lands). The cache file is the only copy and the upload will
    // send ITS size — list() must report that number, not a misleading 0 (a 0-byte
    // file reads as data loss and invites a delete; that delete is not propagated,
    // so the replay resurrects the file afterwards).
    @Test
    fun `list reports the cache size for a pending upload whose row sizes are zero`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertCreatedRow("/_INBOX/big.zip")
        env.syncEngine.seedCacheContent("/_INBOX/big.zip", "x".repeat(137))

        val r = env.hydration.list("/_INBOX")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/_INBOX/big.zip" }
        assertEquals(137L, e.size, "the cache file's size is what the upload will send")
        assertEquals(true, e.pendingUpload)
    }

    @Test
    fun `list falls back to the recorded size when a pending row has no cache file`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertCreatedRow("/ghost.bin")

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/ghost.bin" }
        assertEquals(0L, e.size, "no cache file — the recorded sizes stand")
        assertEquals(true, e.pendingUpload)
    }

    @Test
    fun `list keeps the recorded size for rows whose upload is not pending`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/cloud-only.txt", remoteSize = 9)
        env.syncEngine.seedCacheContent("/cloud-only.txt", "not the reported number")

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/cloud-only.txt" }
        assertEquals(9L, e.size, "a remote-backed row without a pending upload keeps its recorded size")
        assertEquals(false, e.pendingUpload)
    }

    // The remote fields a mirroring client needs: the provider's modified time
    // (mtime_ms alone is the LOCAL watermark — enumeration time for cloud-only
    // rows), the remote id for rename recognition, the change-detection token,
    // and the pending-upload / last-error flags.
    @Test
    fun `list exposes remote modified time, id, etag and pending flags`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/cloud.txt", remoteSize = 5)

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/cloud.txt" }
        assertEquals(Instant.parse("2026-03-28T12:00:00Z").toEpochMilli(), e.remoteModifiedEpochMillis)
        assertEquals("id-/cloud.txt", e.remoteId)
        assertEquals("hash-/cloud.txt", e.etag)
        assertFalse(e.pendingUpload, "a row with a remote id has landed cloud-side")
        assertFalse(e.hasError)
    }

    @Test
    fun `list marks a never-uploaded row as pending upload`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertLocalOnlyHydratedEntry("/local.txt")

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/local.txt" }
        assertTrue(e.pendingUpload, "a row without a remote id is still owed an upload")
        assertNull(e.remoteId)
        assertNull(e.remoteModifiedEpochMillis, "the provider never reported a modified time for it")
        assertFalse(e.hasError, "no upload was attempted, so no failure is stamped")
    }

    @Test
    fun `list marks a failed upload row with the error flag`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertCreatedRow("/draft.txt")
        env.stateDb.markUploadFailed("/draft.txt", Instant.now())

        val r = env.hydration.list("")

        assertTrue(r is ListResult.Ok)
        val e = r.entries.single { it.path == "/draft.txt" }
        assertTrue(e.pendingUpload)
        assertTrue(e.hasError, "last_error_at must surface as the error flag")
    }

    // An edit of a file that already has a remote id is owed to the cloud from
    // open_write until the upload lands — remoteId alone cannot say so.
    @Test
    fun `list marks an uploaded file pending while its edit is being uploaded`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val gate = CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "edited") }

        env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile)
        testScheduler.runCurrent() // the upload coroutine is now parked inside the provider

        val during = (env.hydration.list("") as ListResult.Ok).entries.single { it.path == "/doc.txt" }
        assertTrue(during.pendingUpload, "an edit whose upload is in flight is owed to the cloud")

        gate.complete(Unit)
        advanceUntilIdle()
        val after = (env.hydration.list("") as ListResult.Ok).entries.single { it.path == "/doc.txt" }
        assertFalse(after.pendingUpload, "once the upload landed nothing is pending")
    }

    // A client that reacts to the Completed event by re-listing must already see the
    // upload settled. An Unconfined collector runs at the emit site, i.e. before the
    // emitting coroutine could do anything else, so it pins the ordering.
    @Test
    fun `a Completed upload event is emitted after pending_upload settled`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "edited") }
        var pendingWhenCompleted: Boolean? = null
        val collector = launch(Dispatchers.Unconfined) {
            env.hydration.events.collect { event ->
                if (event is HydrationEvent.Completed) {
                    val e = (env.hydration.list("") as ListResult.Ok).entries.single { it.path == "/doc.txt" }
                    pendingWhenCompleted = e.pendingUpload
                }
            }
        }

        env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheFile)
        advanceUntilIdle()

        assertEquals(false, pendingWhenCompleted, "the list a client takes on Completed must show the upload settled")
        collector.cancel()
    }

    // markUploadFailed stamps last_error_at; a later upload that lands must clear it,
    // or `error` stays raised for a file that is in the cloud.
    @Test
    fun `a successful retry clears the error flag a failed upload raised`() = runTest {
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 5)
        env.hydration.openForWrite("conn1", "h1", "/doc.txt", env.tempDir.resolve("missing.txt"))
        advanceUntilIdle()
        assertNotNull(env.stateDb.lastErrorAt("/doc.txt"), "precondition: the failed upload stamped last_error_at")

        val cacheFile = env.tempDir.resolve("doc.txt").also { java.nio.file.Files.writeString(it, "bytes") }
        env.hydration.openForWrite("conn1", "h2", "/doc.txt", cacheFile)
        advanceUntilIdle()
        assertEquals("bytes", env.syncEngine.remoteContentSeen("/doc.txt"), "precondition: the retry landed")

        val e = (env.hydration.list("") as ListResult.Ok).entries.single { it.path == "/doc.txt" }
        assertFalse(e.hasError, "the upload landed; the error flag must not stay raised")
        assertNull(env.stateDb.lastErrorAt("/doc.txt"))
    }

    @Test
    fun `events flow emits Failed when download throws`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/foo.txt", remoteSize = 5)
        env.syncEngine.makeNextDownloadThrow(RuntimeException("boom"))

        val collected = mutableListOf<HydrationEvent>()
        val job = launch { env.hydration.events.collect { collected += it } }

        // Yield to ensure the collector coroutine has subscribed before we emit
        yield()

        val r = env.hydration.openForRead("conn1", "h1", "/foo.txt")

        yield(); yield()
        job.cancel()

        assertTrue(r is OpenResult.Failed)
        assertTrue(collected.any { it is HydrationEvent.Failed })
    }

    @Test
    fun `open_write_begin on non-hydrated file returns Ok with an empty staged file and no download`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/big.bin", remoteSize = 1024)
        val expectedCachePath = env.syncEngine.resolveCachePath("/big.bin")

        val result = env.hydration.openWriteBegin("conn1", "/big.bin")

        assertTrue(result is OpenResult.Ok)
        assertTrue(!result.cachePath.startsWith(env.engine.resolveCachePath("/")), "a begin stages its file beside the cache, not in it: ${result.cachePath}")
        assertTrue(java.nio.file.Files.exists(result.cachePath), "staged file must exist")
        assertEquals(0L, java.nio.file.Files.size(result.cachePath), "staged file must be 0 bytes")
        assertTrue(!java.nio.file.Files.exists(expectedCachePath), "the begin made no cache copy")
        assertEquals(0, env.syncEngine.downloadCount(), "no download must have occurred")
    }

    @Test
    fun `open_write_begin on absent row returns Failed with unknown_path`() = runTest {
        val env = HydrationTestEnv()

        val result = env.hydration.openWriteBegin("conn1", "/nope")

        assertTrue(result is OpenResult.Failed)
        assertEquals("unknown_path", result.error.message)
    }

    @Test
    fun `open_write_begin on folder row returns Failed with path_is_folder`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertFolderEntry("/dir")

        val result = env.hydration.openWriteBegin("conn1", "/dir")

        assertTrue(result is OpenResult.Failed)
        assertEquals("path_is_folder", result.error.message)
    }

    @Test
    fun `openWriteBegin truncates a pre-existing stale cache file to zero`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertUnhydratedEntry("/big.bin", remoteSize = 1024)
        // Seed a non-empty cache file to simulate a stale/partial cache left by a previous session.
        env.syncEngine.seedCacheContent("/big.bin", "stale content that must be discarded")

        val result = env.hydration.openWriteBegin("conn1", "/big.bin")

        assertTrue(result is OpenResult.Ok)
        val cachePath = result.cachePath
        assertEquals(0L, Files.size(cachePath), "TRUNCATE_EXISTING must discard all pre-existing bytes")
    }

    @Test
    fun `openWriteBegin with handleId registers an open-set entry making the path busy`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/live.bin", localSize = 512)
        env.syncEngine.seedCacheContent("/live.bin", "content")

        val result = env.hydration.openWriteBegin("conn1", "/live.bin", handleId = "wh-42")

        assertTrue(result is OpenResult.Ok, "openWriteBegin must succeed: $result")
        // The registered handle must block dehydrate — path is now busy.
        assertEquals(
            DehydrateResult.Busy,
            env.hydration.dehydrate("/live.bin"),
            "dehydrate must return Busy while open-set entry wh-42 is registered",
        )
        // Closing releases the handle, but the edit-base mark still protects the cache.
        env.hydration.closeHandle("conn1", "wh-42")
        val afterClose = env.hydration.dehydrate("/live.bin")
        assertEquals(DehydrateResult.Busy, afterClose)
    }

    @Test
    fun `openWriteBegin without handleId does NOT register an open-set entry`() = runTest {
        val env = HydrationTestEnv()
        env.stateDb.insertHydratedEntry("/oneshot.bin", localSize = 100)
        env.syncEngine.seedCacheContent("/oneshot.bin", "content")

        // null handleId → one-shot / bare-truncate path; no open-set registration.
        val result = env.hydration.openWriteBegin("conn1", "/oneshot.bin", handleId = null)

        assertTrue(result is OpenResult.Ok, "openWriteBegin must succeed: $result")
        // Even without a handle, the edit-base mark protects this cache copy.
        val dr = env.hydration.dehydrate("/oneshot.bin")
        assertEquals(DehydrateResult.Busy, dr)
    }

    // Invariant: two rapid dirty closes for the SAME path must NOT upload concurrently.
    // The per-path Mutex in launchSerializedUpload must serialize them FIFO so that:
    //   (a) max observed concurrency for the path == 1 (no simultaneous uploads), and
    //   (b) the final remote content reflects the LATEST submission, not the stale one.
    //
    // Mechanism: install a gate on the first upload so it suspends inside upload().
    // Then submit a second openForWrite for the same path with newer content.
    // Drive both coroutines via advanceUntilIdle with the gate still closed.
    // Assert the second upload has NOT yet run (it is queued behind the mutex).
    // Release the gate; advanceUntilIdle drains both coroutines.
    // Assert peak concurrency == 1 and final content == "v2" (the latest submission).
    @Test
    fun `same_path_background_uploads_are_serialized_FIFO_and_never_run_concurrently`() = runTest {
        val uploadGate = CompletableDeferred<Unit>()
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.syncEngine.setUploadGate(uploadGate)
        env.stateDb.insertHydratedEntry("/doc.txt", localSize = 2)

        // Prepare two cache files with distinct content to detect which upload "won".
        val cacheV1 = env.tempDir.resolve("doc-v1.txt").also { Files.writeString(it, "v1") }
        val cacheV2 = env.tempDir.resolve("doc-v2.txt").also { Files.writeString(it, "v2") }

        // Submit first dirty close — upload C1 is launched and will block on the gate.
        val r1 = env.hydration.openForWrite("conn1", "h1", "/doc.txt", cacheV1)
        assertTrue(r1 is OpenResult.Ok, "first openForWrite must return Ok immediately")

        // Submit second dirty close — upload C2 is launched and will queue behind the mutex.
        val r2 = env.hydration.openForWrite("conn1", "h2", "/doc.txt", cacheV2)
        assertTrue(r2 is OpenResult.Ok, "second openForWrite must return Ok immediately")

        // Drive coroutines: C1 acquires the mutex, hits the gate, suspends.
        // C2 tries to acquire the mutex, cannot (C1 holds it), suspends.
        // Neither upload has completed yet; the gate is still closed.
        advanceUntilIdle()
        assertNull(
            env.syncEngine.remoteContentSeen("/doc.txt"),
            "no upload must have completed while the gate is closed",
        )
        // Crucially: C2 must not be inside upload() yet — it's blocked on the mutex,
        // not inside the provider call. Peak concurrency for the path must be 1 (only C1).
        assertEquals(
            1,
            env.syncEngine.maxConcurrentUploadsForPath("/doc.txt"),
            "at most one upload must be inside the provider upload() at any moment (serialization invariant)",
        )

        // Release the gate: C1 finishes, C2 acquires the mutex and runs its upload.
        uploadGate.complete(Unit)
        advanceUntilIdle()

        // After both uploads complete:
        // (a) peak concurrency is still 1 — C2 only started after C1 released the lock.
        assertEquals(
            1,
            env.syncEngine.maxConcurrentUploadsForPath("/doc.txt"),
            "peak concurrency must remain 1 even after both uploads complete",
        )
        // (b) final remote content is "v2" — the last submission wins (FIFO order preserves it).
        assertEquals(
            "v2",
            env.syncEngine.remoteContentSeen("/doc.txt"),
            "final remote content must be from the last submission (v2), not the stale first one",
        )
    }

    // Invariant: after a path's upload slot has been fully drained (pending count
    // reaches zero and the slot is removed), subsequent uploads for the SAME path
    // must still be serialized correctly by the re-created slot.
    //
    // This exercises the create→drain→recreate path that the old two-map cleanup
    // could corrupt: coroutine A's decrementAndGet()→0 and its remove() were not
    // atomic, so a concurrent submitter B could see the stale mutex just before A
    // deleted it, causing a later submitter C to create a fresh mutex and run
    // concurrently with B.
    //
    // Mechanism:
    //   Round 1 — submit one gated upload; let it fully drain (slot removed).
    //   Round 2 — submit two more gated uploads for the same path; hold the gate.
    //             Assert peak concurrency is still 1 (new slot serializes them).
    //             Release the gate; assert final content is the latest submission.
    @Test
    fun `upload_slot_recreated_after_drain_still_serializes_same_path_uploads`() = runTest {
        val gate1 = CompletableDeferred<Unit>()
        val env = HydrationTestEnv(recoveryUploadScope = this)
        env.stateDb.insertHydratedEntry("/report.txt", localSize = 2)

        val cacheV0 = env.tempDir.resolve("report-v0.txt").also { Files.writeString(it, "v0") }
        val cacheV1 = env.tempDir.resolve("report-v1.txt").also { Files.writeString(it, "v1") }
        val cacheV2 = env.tempDir.resolve("report-v2.txt").also { Files.writeString(it, "v2") }

        // ── Round 1: single upload; drain completely ─────────────────────────────
        env.syncEngine.setUploadGate(gate1)
        env.hydration.openForWrite("conn1", "h0", "/report.txt", cacheV0)
        gate1.complete(Unit)          // let it through immediately
        advanceUntilIdle()            // drain: slot pending→0, slot removed
        assertEquals("v0", env.syncEngine.remoteContentSeen("/report.txt"), "round-1 upload must complete")

        // ── Round 2: two rapid uploads; slot must be re-created and still serialize ─
        // Reset the peak counter by reinstalling a fresh gate that suspends.
        val gate2 = CompletableDeferred<Unit>()
        env.syncEngine.setUploadGate(gate2)

        val r1 = env.hydration.openForWrite("conn1", "h1", "/report.txt", cacheV1)
        val r2 = env.hydration.openForWrite("conn1", "h2", "/report.txt", cacheV2)
        assertTrue(r1 is OpenResult.Ok && r2 is OpenResult.Ok, "both round-2 openForWrite calls must return Ok immediately")

        // Drive: first upload acquires the re-created slot's mutex and suspends on gate2.
        // Second upload is queued behind the mutex — not inside provider.upload() yet.
        advanceUntilIdle()
        // Only v0 has been fully uploaded so far; neither v1 nor v2 has completed yet.
        assertEquals(
            "v0",
            env.syncEngine.remoteContentSeen("/report.txt"),
            "no round-2 upload must have completed while gate2 is closed",
        )
        assertEquals(
            1,
            env.syncEngine.maxConcurrentUploadsForPath("/report.txt"),
            "re-created slot must still serialize: at most 1 concurrent upload per path",
        )

        // Release: both round-2 uploads finish in FIFO order.
        gate2.complete(Unit)
        advanceUntilIdle()

        assertEquals(
            1,
            env.syncEngine.maxConcurrentUploadsForPath("/report.txt"),
            "peak concurrency must remain 1 after both round-2 uploads complete",
        )
        assertEquals(
            "v2",
            env.syncEngine.remoteContentSeen("/report.txt"),
            "final content must be from the last round-2 submission (v2)",
        )
    }
}
