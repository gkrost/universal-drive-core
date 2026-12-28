package org.krost.unidrive.sync

import org.krost.unidrive.*
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import org.krost.unidrive.testing.TestScratch

// gkrost/unidrive-cli#419: the engine calls a provider from several threads at once (the relocator downloads up to
// four files in parallel on Dispatchers.IO), so every call history and the file store a transfer writes are
// thread-safe. A plain ArrayList loses entries under concurrent add, or throws ArrayIndexOutOfBoundsException from its
// grow step, which is what made RelocateCommandTest fail now and then. Reads after the run need no lock.
private fun <T> syncList(): MutableList<T> = java.util.Collections.synchronizedList(ArrayList())

// The in-memory provider the engine tests drive. A test fixture (java-test-fixtures) so the mount
// front-end's tests in :app:hydration build their SyncEngine host on the same fake as the mirror
// tests here, without a test dependency from this module on :app:hydration.
class FakeCloudProvider : CloudProvider {
    // A drive of unique names (#268: the interface default is now twins possible).
    override val allowsDuplicateNames = false

    override val id = "fake"
    override val displayName = "Fake"
    override var isAuthenticated = true

    var supportsFastBootstrap = false
    var deltaFromLatestCalls = 0
    var deltaCalls = 0
    val deltaCursorArguments: MutableList<String?> = syncList()

    // archive#396: null = hashless provider (Internxt-style, the default); set before the
    // engine is constructed to stand in for a hash-capable one (OneDrive-style).
    var hashAlgorithmOverride: HashAlgorithm? = null

    override fun hashAlgorithm(): HashAlgorithm? = hashAlgorithmOverride

    // archive#309: the case policy the fake declares; the interface default (folding) unless a test sets another.
    override var caseSensitivity: CaseSensitivity = CaseSensitivity.INSENSITIVE_PRESERVING

    override fun capabilities(): Set<org.krost.unidrive.Capability> =
        buildSet {
            add(org.krost.unidrive.Capability.Delta)
            add(org.krost.unidrive.Capability.VerifyItem)
            if (supportsFastBootstrap) add(org.krost.unidrive.Capability.FastBootstrap)
            if (implicitFolders) add(org.krost.unidrive.Capability.ImplicitFolders)
            if (batchDelete) add(org.krost.unidrive.Capability.BatchDelete)
        }

    // Declares BatchDelete, as S3 does; every deleteMany call is recorded as its batch of (remoteId, remotePath) and each item still
    // goes through the item's own deleteById, so deleteThrowByPath and the other delete knobs answer per item.
    var batchDelete = false
    val deleteManyBatches: MutableList<List<Pair<String, String>>> = java.util.Collections.synchronizedList(mutableListOf())

    override suspend fun deleteMany(items: List<org.krost.unidrive.DeleteRequest>): List<Throwable?> {
        deleteManyBatches.add(items.map { it.remoteId to it.remotePath })
        return items.map { deleteOneCatching(it) }
    }

    // #575: declares ImplicitFolders, as S3 does; implicitFolder answers without a request and is counted.
    var implicitFolders = false
    val implicitFolderCalls: MutableList<String> = java.util.Collections.synchronizedList(mutableListOf())

    override fun implicitFolder(path: String): org.krost.unidrive.CapabilityResult<CloudItem> {
        implicitFolderCalls.add(path)
        return org.krost.unidrive.CapabilityResult.Success(
            CloudItem(
                id = "id-$path",
                name = path.substringAfterLast("/"),
                path = path,
                size = 0,
                isFolder = true,
                modified = null,
                created = null,
                hash = null,
                mimeType = null,
            ),
        )
    }

    override suspend fun deltaFromLatest(scanContext: org.krost.unidrive.ScanContext?): org.krost.unidrive.CapabilityResult<DeltaPage> {
        deltaFromLatestCalls++
        return if (supportsFastBootstrap) {
            org.krost.unidrive.CapabilityResult.Success(
                DeltaPage(items = emptyList(), cursor = deltaCursor, hasMore = false),
            )
        } else {
            org.krost.unidrive.CapabilityResult.Unsupported(
                org.krost.unidrive.Capability.FastBootstrap,
                "fake provider opts out",
            )
        }
    }

    var deltaItems = listOf<CloudItem>()
    var deltaCursor = "cursor-1"

    // archive#321: runs at the top of every delta() call, so a test can land a state.db write
    // mid-gather (a mount write-back completing while a long enumeration walks).
    var duringDelta: (() -> Unit)? = null

    // The suspending twin of duringDelta: a test waits for something here without blocking a thread the engine needs.
    var suspendDuringDelta: (suspend () -> Unit)? = null

    // Multi-page delta driver: when non-empty, successive delta() calls
    // return successive entries (last page has hasMore=false). Lets a test
    // drive the streaming gather across ≥2 pages (the single-page deltaItems
    // path always returns hasMore=false). Each entry is (items, cursor).
    var deltaPages: List<Pair<List<CloudItem>, String>> = emptyList()
    private var deltaPageIndex = 0
    val uploadedPaths: MutableList<String> = syncList()
    val uploadAttempts: MutableList<String> = syncList()
    val uploadThrowByPath = mutableMapOf<String, Throwable>()
    val deletedPaths: MutableList<String> = syncList()
    val files: MutableMap<String, ByteArray> = java.util.concurrent.ConcurrentHashMap()

    // archive#123: created-folder order, captured under the bounded-concurrency
    // create-folder run. Thread-safe because createFolder runs from
    // concurrent coroutines; the synchronized list preserves completion
    // order for the parent-before-child ordering assertion. Call history only: a later move or delete does not
    // rewrite it, and the move checks read the live state in liveItems instead.
    val createdFolders: MutableList<String> = java.util.Collections.synchronizedList(mutableListOf())

    // gkrost/unidrive-cli#64 review: the live state the move checks consult, kept apart from the call history
    // (createdFolders, movedPaths, deletedPaths) and from what a test seeds (deltaItems, metadataOverride).
    // liveItems maps path -> isFolder for what the fake itself placed: the folders createFolder made and whatever
    // a move carried to a new path; delete drops its entries. retiredSeeds holds, by identity, the seeded listing
    // entries a move took away from their old path, so that path is free again while an entry a test seeds
    // afterwards still counts.
    private val liveItems = java.util.concurrent.ConcurrentHashMap<String, Boolean>()
    private val retiredSeeds: MutableSet<CloudItem> =
        java.util.Collections.synchronizedSet(
            java.util.Collections.newSetFromMap(java.util.IdentityHashMap<CloudItem, Boolean>()),
        )

    // Paths whose createFolder must throw, simulating a single provider
    // mkdir failure mid-bulk-import (the rest of the plan must still apply).
    val createFolderFailPaths: MutableSet<String> = mutableSetOf()

    var downloadFailCount = 0
    var uploadFailCount = 0
    var deleteFailCount = 0
    var deltaFailCount = 0
    var authFailOnDownload = false
    var authFailOnUpload = false
    // archive#110: when true, delta() throws DeltaCursorExpiredException if called
    // with a non-null cursor (simulating an aged-out OneDrive delta cursor),
    // and clears itself after the first throw so the recovery full-enum
    // (cursor=null) proceeds normally.
    var deltaThrowExpiredOnResumedCursor = false

    // Paths for which downloadById / download should throw the
    // permanent-failure signal (e.g. Internxt "Bucket entry … not found").
    // Mirrors the live 1,248-retry incident shape — the engine must
    // quarantine the row instead of retrying forever.
    val permanentDownloadFailurePaths: MutableSet<String> = mutableSetOf()

    override suspend fun authenticate() {}

    override suspend fun logout() {}

    // archive#116: pre-existing remote tree the fast-bootstrap planner can't see.
    // Keyed by parent path; listChildren returns the configured children so a
    // test can stage top-level folders that already exist on the cloud.
    val childrenByParent = mutableMapOf<String, List<CloudItem>>()

    // archive#419: every listChildren() path, and per-path exceptions to throw from it, so a
    // reaper test can prove which directories were probed and simulate a 404 on one.
    val listChildrenCalls: MutableList<String> = syncList()
    val listChildrenThrow = mutableMapOf<String, Throwable>()

    override suspend fun listChildren(path: String): List<CloudItem> {
        listChildrenCalls.add(path)
        listChildrenThrow[path]?.let { throw it }
        return childrenByParent[path] ?: emptyList()
    }

    // archive#504 review: when set, getMetadata throws it (a remote item that is gone, an outage).
    var getMetadataError: Exception? = null

    // archive#531: folders that exist remotely but are invisible to the delta (the fast-bootstrap
    // adopted cursor never enumerated them) — getMetadata sees them, the delta does not.
    val remoteFoldersExisting = mutableSetOf<String>()

    // gkrost/unidrive-cli#57: what getMetadata answers for a path before the delta items: the provider's own current view,
    // which may be newer than the delta the engine gathered.
    val metadataOverride = mutableMapOf<String, CloudItem>()

    override suspend fun getMetadata(path: String): CloudItem {
        getMetadataError?.let { throw it }
        metadataOverride[path]?.let { return it }
        if (path in remoteFoldersExisting) {
            return CloudItem(
                id = "exists-" + path,
                name = path.substringAfterLast("/"),
                path = path,
                size = 0,
                isFolder = true,
                modified = Instant.now(),
                created = Instant.now(),
                hash = null,
                mimeType = null,
            )
        }
        return deltaItems.first { it.path == path }
    }

    // Runs at the top of every download, before anything is written. A test throws an Error here to stand in
    // for a process that dies mid-pass: none of the engine's catch clauses (they take Exception) runs for it.
    var beforeDownload: ((remotePath: String) -> Unit)? = null

    // A download of a path in here waits for its gate before it writes anything (cancellable, unlike beforeDownload).
    val downloadGates: MutableMap<String, kotlinx.coroutines.CompletableDeferred<Unit>> = java.util.concurrent.ConcurrentHashMap()

    override suspend fun download(
        remotePath: String,
        destination: Path,
    ): Long {
        beforeDownload?.invoke(remotePath)
        downloadGates[remotePath]?.await()
        if (authFailOnDownload) throw AuthenticationException("Token expired")
        if (remotePath in permanentDownloadFailurePaths) {
            throw org.krost.unidrive.PermanentDownloadFailureException(
                "Bucket entry for $remotePath not found",
            )
        }
        if (downloadFailCount > 0) {
            downloadFailCount--
            throw ProviderException("Network timeout on download")
        }
        downloadByPathCalls.add(remotePath)
        val content = files[remotePath] ?: throw ProviderException("Not found: $remotePath")
        Files.createDirectories(destination.parent)
        Files.write(destination, content)
        return content.size.toLong()
    }

    // UD-225b: track id-vs-path dispatch separately so tests can verify the
    // engine takes the fast/robust path when the action carries a remoteId.
    // Default base impl in CloudProvider delegates to download(); this
    // override lets us count both call paths distinctly.
    val downloadByIdCalls: MutableList<Pair<String, String>> = syncList() // (remoteId, remotePath)
    val downloadByPathCalls: MutableList<String> = syncList()
    // The wall-clock start of each downloadByIdWithHash call, by remote path: the
    // bandwidth tests assert on the provider's own accounting (transfer starts
    // spaced by the shared budget), not on spans measured around the engine.
    val downloadStartNanosByPath = java.util.concurrent.ConcurrentHashMap<String, Long>()
    var afterDownloadWrite: ((Path) -> Unit)? = null

    // C8 follow-up: observe per-path download concurrency so a test can prove
    // same-path transfers are serialized. downloadDelayMs opens an overlap window
    // (a suspension point) so a non-serialized race would surface peak concurrency 2.
    var downloadDelayMs: Long = 0L
    val maxConcurrentDownloadsByPath = java.util.concurrent.ConcurrentHashMap<String, Int>()
    private val activeDownloadsByPath = java.util.concurrent.ConcurrentHashMap<String, Int>()

    // Runs inside every id-addressed download, in the transfer's own coroutine, so a test can look at the coroutine
    // tree the engine runs its transfers in (how many coroutines are alive while it transfers).
    var duringDownload: (suspend () -> Unit)? = null

    private suspend fun trackDownloadConcurrency(remotePath: String) {
        val active = (activeDownloadsByPath[remotePath] ?: 0) + 1
        activeDownloadsByPath[remotePath] = active
        maxConcurrentDownloadsByPath[remotePath] =
            maxOf(maxConcurrentDownloadsByPath[remotePath] ?: 0, active)
        if (downloadDelayMs > 0) kotlinx.coroutines.delay(downloadDelayMs)
        duringDownload?.invoke()
    }

    override suspend fun downloadById(
        remoteId: String,
        remotePath: String,
        destination: Path,
    ): Long = downloadByIdWithHash(remoteId, remotePath, destination).bytesWritten

    // gkrost/unidrive-cli#567: false = a provider that does not hash while it writes (S3): the receipt carries no SHA-256, so
    // the engine reads the placed file itself when the row needs a local hash. The default keeps the receipt a streaming
    // provider (Internxt) gives.
    var reportDownloadSha256: Boolean = true

    override suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): DownloadReceipt {
        beforeDownload?.invoke(remotePath)
        downloadGates[remotePath]?.await()
        if (authFailOnDownload) throw AuthenticationException("Token expired")
        if (remotePath in permanentDownloadFailurePaths) {
            throw org.krost.unidrive.PermanentDownloadFailureException(
                "Bucket entry for $remotePath not found",
            )
        }
        if (downloadFailCount > 0) {
            downloadFailCount--
            throw ProviderException("Network timeout on download")
        }
        downloadByIdCalls.add(remoteId to remotePath)
        downloadStartNanosByPath[remotePath] = System.nanoTime()
        trackDownloadConcurrency(remotePath)
        val content = files[remotePath] ?: throw ProviderException("Not found: $remotePath")
        Files.createDirectories(destination.parent)
        Files.write(destination, content)
        targetMtimeMillis?.let { Files.setLastModifiedTime(destination, java.nio.file.attribute.FileTime.fromMillis(it)) }
        val receipt = DownloadReceipt(
            bytesWritten = content.size.toLong(),
            plaintextSha256 = if (reportDownloadSha256) {
                java.security.MessageDigest.getInstance("SHA-256").digest(content).joinToString("") { "%02x".format(it) }
            } else {
                null
            },
            stagedSize = Files.size(destination),
            stagedMtimeMillis = Files.getLastModifiedTime(destination).toMillis(),
            mtimeAppliedBeforePlacement = targetMtimeMillis != null,
        )
        afterDownloadWrite?.invoke(destination)
        activeDownloadsByPath[remotePath] = (activeDownloadsByPath[remotePath] ?: 1) - 1
        return receipt
    }

    var lastUploadExistingRemoteId: String? = null
        private set

    // gkrost/unidrive-cli#57: (remotePath, ifMatchETag) of every upload attempt, and a stand-in for a provider with conditional
    // writes: when it answers true for (remotePath, existingRemoteId, ifMatchETag) the upload is refused as a conflict.
    val uploadIfMatches: MutableList<Pair<String, String?>> = syncList()
    var refuseUpload: ((remotePath: String, existingRemoteId: String?, ifMatchETag: String?) -> Boolean)? = null

    // archive#417: when set, upload() reports this as the item's modified time (what a real
    // provider returns for the write: the time the server will list next).
    var uploadModified: Instant? = null

    // Runs after upload() has read the bytes it sends, to model a local edit that lands
    // while a long upload is still in flight.
    var duringUpload: ((Path) -> Unit)? = null

    // gkrost/unidrive-cli#393: how many times upload() read the source file (once per call: it reads the bytes it sends), so
    // a test can state that a file is read exactly once per upload, and a stand-in for a provider that hashes the source while
    // it sends (Internxt's encrypt pass): when set, the answer carries CloudItem.sentSha256 = this function of the bytes.
    val uploadSourceReads = java.util.concurrent.atomic.AtomicInteger()
    var reportSentSha256: ((ByteArray) -> String)? = null

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem = uploadBytes(localPath, { Files.readAllBytes(localPath) }, remotePath, existingRemoteId, ifMatchETag)

    // GHSA-2gr6 item 2: a source that no file holds (X-tra's ciphertext) is read through its own open.
    override suspend fun upload(
        source: org.krost.unidrive.UploadSource,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem =
        source.localPath?.let { upload(it, remotePath, existingRemoteId, ifMatchETag, onProgress) }
            ?: uploadBytes(null, { source.open(0).use { it.readAllBytes() } }, remotePath, existingRemoteId, ifMatchETag)

    private fun uploadBytes(
        localPath: Path?,
        read: () -> ByteArray,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
    ): CloudItem {
        uploadAttempts.add(remotePath)
        uploadIfMatches.add(remotePath to ifMatchETag)
        uploadThrowByPath[remotePath]?.let { throw it }
        if (refuseUpload?.invoke(remotePath, existingRemoteId, ifMatchETag) == true) {
            throw RemoteConflictException("'$remotePath' changed since it was last synced")
        }
        if (enforceIfMatch && ifMatchETag != null) {
            val current = versionTokenOf(remotePath)
            if (current != null && current != ifMatchETag) {
                throw RemoteConflictException("'$remotePath' changed since it was last synced")
            }
        }
        lastUploadExistingRemoteId = existingRemoteId
        if (authFailOnUpload) throw AuthenticationException("Token expired")
        if (uploadFailCount > 0) {
            uploadFailCount--
            throw ProviderException("Network timeout on upload")
        }
        uploadedPaths.add(remotePath)
        val content = read()
        uploadSourceReads.incrementAndGet()
        files[remotePath] = content
        // The hash is of the bytes just sent. duringUpload may change the local file afterwards, and that edit is a
        // later upload, not this one.
        val hash = hashOf(content)
        localPath?.let { duringUpload?.invoke(it) }
        return CloudItem(
            id = "id-$remotePath",
            name = remotePath.substringAfterLast("/"),
            path = remotePath,
            size = content.size.toLong(),
            isFolder = false,
            modified = uploadModified ?: Instant.now(),
            created = Instant.now(),
            hash = hash,
            mimeType = null,
            sentSha256 = reportSentSha256?.invoke(content),
        ).also(::answered)
    }

    // gkrost/unidrive-cli#187: the conditional write, on by default. An upload whose ifMatchETag names another version than
    // the one the fake holds at the path is refused as a conflict, as a provider with conditional writes refuses it. The
    // version the fake holds is the token of its own last answer for the path (an upload's or a move's: the item's
    // version, else its hash), unless a test set metadataOverride, the provider's current view; for a path it never
    // answered for, the seeded listing's item. A path with none of these is not checked: the fake cannot tell.
    // A test that wants the old permissive fake sets this false.
    var enforceIfMatch: Boolean = true

    // Opt-in: a hashless stand-in answers a fresh token per upload instead of the constant, so a stale writer racing a
    // second hashless upload is told apart (with the constant, every hashless upload leaves the token the next one echoes).
    var uniqueUploadTokens: Boolean = false
    private val uploadTokenSeq = java.util.concurrent.atomic.AtomicInteger()
    private val answeredTokens = java.util.concurrent.ConcurrentHashMap<String, String>()

    private fun tokenOf(item: CloudItem): String? = item.version ?: item.hash

    private fun answered(item: CloudItem) {
        if (item.isFolder) return
        tokenOf(item)?.let { answeredTokens[item.path] = it } ?: answeredTokens.remove(item.path)
    }

    /** The version token the fake holds for [path], or null when it cannot tell (see [enforceIfMatch]). */
    fun versionTokenOf(path: String): String? {
        if (deletedPaths.any { d -> path == d || path.startsWith("$d/") } && !answeredTokens.containsKey(path)) return null
        metadataOverride[path]?.takeIf { it !in retiredSeeds && !it.deleted && !it.isFolder }?.let { return tokenOf(it) }
        answeredTokens[path]?.let { return it }
        return deltaItems.lastOrNull { it.path == path && it !in retiredSeeds }?.takeIf { !it.deleted && !it.isFolder }?.let(::tokenOf)
    }

    // gkrost/unidrive-cli#187: a hash-capable stand-in answers the bytes' own hash, the one HashVerifier computes, so a
    // row whose recorded remote hash a regression corrupts no longer compares equal to every upload. A hashless
    // stand-in (the default) still answers the constant, which is not a content hash; the conditional write is
    // enforced against it like any token (see enforceIfMatch).
    private fun hashOf(bytes: ByteArray): String {
        val algorithm =
            hashAlgorithmOverride
                ?: return if (uniqueUploadTokens) "uploaded-${uploadTokenSeq.incrementAndGet()}" else "uploaded"
        val tmp = TestScratch.file("unidrive-fake-hash", ".bin")
        try {
            Files.write(tmp, bytes)
            return HashVerifier.computeHash(tmp, algorithm)
                ?: error("hash algorithm $algorithm produced no hash")
        } finally {
            Files.deleteIfExists(tmp)
        }
    }

    // When non-null, the NEXT delete() call throws this exception (single-use, cleared after throw).
    var deleteThrow: Throwable? = null

    // archive#419: per-path variant of deleteThrow (not single-use), for failing one specific delete.
    val deleteThrowByPath = mutableMapOf<String, Throwable>()

    // UD-225b shape, for deletes: the (remoteId, remotePath) of every id-addressed delete call,
    // so tests can verify a caller deletes by id and not by re-resolving the path.
    val deleteByIdCalls: MutableList<Pair<String, String>> = syncList() // (remoteId, remotePath)

    override suspend fun deleteById(
        remoteId: String,
        remotePath: String,
    ) {
        deleteByIdCalls.add(remoteId to remotePath)
        delete(remotePath)
    }

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        deleteThrowByPath[remotePath]?.let { throw it }
        deleteThrow?.also { deleteThrow = null; throw it }
        if (deleteFailCount > 0) {
            deleteFailCount--
            throw ProviderException("Network timeout on delete")
        }
        deletedPaths.add(remotePath)
        liveItems.keys.removeIf { it == remotePath || it.startsWith("$remotePath/") }
        answeredTokens.keys.removeIf { it == remotePath || it.startsWith("$remotePath/") }
    }

    override suspend fun createFolder(path: String): CloudItem {
        if (path in createFolderFailPaths) {
            throw ProviderException("Simulated createFolder failure for $path")
        }
        if (path in remoteFoldersExisting) {
            // the live archive#531 shape: 409 nameAlreadyExists from OneDrive
            throw ProviderException("Create folder failed: 409 Conflict - nameAlreadyExists")
        }
        createdFolders.add(path)
        liveItems[path] = true
        return CloudItem(
            id = "id-$path",
            name = path.substringAfterLast("/"),
            path = path,
            size = 0,
            isFolder = true,
            modified = Instant.now(),
            created = Instant.now(),
            hash = null,
            mimeType = null,
        )
    }

    val movedPaths: MutableList<Pair<String, String>> = syncList() // (fromPath, toPath)

    // gkrost/unidrive-cli#64 item 3: a move answers like a real provider's. A source that is not there and a
    // target that already exists are refused; a moved item keeps its id and, for a file, its bytes and size;
    // a moved folder takes the files below it along. A file the fake does not hold is not silently answered
    // with a folder-shaped item any more.
    private fun samePath(
        a: String,
        b: String,
    ): Boolean = if (caseSensitivity == CaseSensitivity.SENSITIVE) a == b else a.equals(b, ignoreCase = true)

    private fun samePathOrUnder(
        a: String,
        prefix: String,
    ): Boolean =
        samePath(a, prefix) ||
            (
                a.length > prefix.length &&
                    a.substring(0, prefix.length + 1).equals("$prefix/", ignoreCase = caseSensitivity != CaseSensitivity.SENSITIVE)
            )

    // The listing a test seeded, as (path, item): the delta items and the metadata overrides a move has not retired.
    private fun liveSeeds(): List<Pair<String, CloudItem>> =
        (deltaItems.map { it.path to it } + metadataOverride.entries.map { it.key to it.value })
            .filter { (_, item) -> item !in retiredSeeds }

    // Paths the fake models as alive: the files it holds, the folders a test staged, the seeded listing a move has
    // not retired — minus what the fake saw deleted — and what the fake itself placed (liveItems, which a delete
    // keeps current, so a folder created again after a delete counts).
    private fun alivePaths(): List<String> {
        val known = files.keys + remoteFoldersExisting + liveSeeds().map { it.first }
        return known.filter { p -> deletedPaths.none { d -> p == d || p.startsWith("$d/") } } + liveItems.keys
    }

    private fun isLiveFolder(path: String): Boolean =
        path in remoteFoldersExisting ||
            liveItems[path] == true ||
            liveSeeds().any { (p, item) -> p == path && item.isFolder }

    // The live-state half of a move: what the fake placed at or under the source goes to the target, the seeded
    // entries there are retired and their repathed copies become the fake's own, and a moved folder's target is
    // recorded as a live folder. The call history (createdFolders) and the seeded listing stay as they were.
    private fun carryLiveState(
        fromPath: String,
        toPath: String,
        movedFolder: Boolean,
    ) {
        fun atOrUnder(p: String) = p == fromPath || p.startsWith("$fromPath/")

        fun repath(p: String) = toPath + p.substring(fromPath.length)
        val placed = liveItems.filterKeys(::atOrUnder)
        placed.keys.forEach { liveItems.remove(it) }
        val seeds = liveSeeds().filter { (p, _) -> atOrUnder(p) }
        seeds.forEach { (_, item) -> retiredSeeds.add(item) }
        placed.forEach { (p, isFolder) -> liveItems[repath(p)] = isFolder }
        seeds.forEach { (p, item) -> liveItems[repath(p)] = item.isFolder }
        if (movedFolder) liveItems[toPath] = true
    }

    private fun targetOccupied(
        fromPath: String,
        toPath: String,
    ): Boolean {
        if (samePath(fromPath, toPath)) return false // the item itself: a case-only rename
        return alivePaths().any { samePathOrUnder(it, toPath) }
    }

    private suspend fun doMove(
        fromPath: String,
        toPath: String,
        carriedId: String?,
        ifMatchETag: String?,
    ): CloudItem {
        moveIfMatch += ifMatchETag
        moveThrowByPath[fromPath]?.let { throw it }
        val content = files[fromPath]
        val subtree =
            if (content != null) {
                emptyMap()
            } else {
                files.filterKeys { it.startsWith("$fromPath/") }
            }
        if (content == null && subtree.isEmpty() && !isLiveFolder(fromPath)) {
            throw ProviderException("Not found: $fromPath")
        }
        if (targetOccupied(fromPath, toPath)) {
            throw ProviderException("Move target already exists: $toPath")
        }
        files.remove(fromPath)
        subtree.keys.forEach { files.remove(it) }
        subtree.forEach { (p, bytes) -> files[toPath + p.substring(fromPath.length)] = bytes }
        content?.let { files[toPath] = it }
        val movedFolderMarkers = remoteFoldersExisting.filter { it == fromPath || it.startsWith("$fromPath/") }
        remoteFoldersExisting.removeAll(movedFolderMarkers.toSet())
        movedFolderMarkers.forEach { remoteFoldersExisting.add(toPath + it.substring(fromPath.length)) }
        // The versions the fake holds at and under the source go along; read before the seeds there are retired.
        val carriedTokens =
            (liveSeeds().map { it.first } + answeredTokens.keys)
                .filter { it == fromPath || it.startsWith("$fromPath/") }
                .distinct()
                .mapNotNull { p -> versionTokenOf(p)?.let { p to it } }
                .toMap()
        carryLiveState(fromPath, toPath, movedFolder = content == null)
        answeredTokens.keys.removeIf { it == fromPath || it.startsWith("$fromPath/") }
        carriedTokens.forEach { (p, token) -> answeredTokens[toPath + p.substring(fromPath.length)] = token }
        movedPaths.add(Pair(fromPath, toPath))
        val id = carriedId ?: "id-$fromPath"
        return if (content != null) {
            CloudItem(
                id = id,
                name = toPath.substringAfterLast("/"),
                path = toPath,
                size = content.size.toLong(),
                isFolder = false,
                modified = Instant.now(),
                created = Instant.now(),
                // A hashless stand-in's hash is its version token, which the move keeps; a content hash is the bytes'.
                hash = if (hashAlgorithmOverride == null) carriedTokens[fromPath] ?: hashOf(content) else hashOf(content),
                mimeType = null,
            ).also(::answered)
        } else {
            CloudItem(
                id = id,
                name = toPath.substringAfterLast("/"),
                path = toPath,
                size = 0,
                isFolder = true,
                modified = Instant.now(),
                created = Instant.now(),
                hash = null,
                mimeType = null,
            )
        }
    }

    override suspend fun move(
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = doMove(fromPath, toPath, carriedId = null, ifMatchETag)

    // A file the fake holds moves with its bytes and keeps the id the caller tracks; a folder moves its
    // subtree and keeps the id it was created or listed with.
    override suspend fun moveById(
        remoteId: String,
        fromPath: String,
        toPath: String,
        ifMatchETag: String?,
    ): CloudItem = doMove(fromPath, toPath, carriedId = remoteId, ifMatchETag)

    // #1623: the ifMatchETag of every move, in order.
    val moveIfMatch = java.util.concurrent.CopyOnWriteArrayList<String?>()

    // gkrost/unidrive-cli#439: per-path throw for a move (by source path), e.g. an Error that stands in for a crash.
    val moveThrowByPath = mutableMapOf<String, Throwable>()

    // UD-360: when set, delta() returns DeltaPage(complete=false) so that
    // tests can exercise the engine's partial-gather suppression path.
    var deltaComplete = true

    // The remote ids delta() reports as unreachable (DeltaPage.unreachableIds): listed by the
    // server, but with no place in the tree because a folder above them is gone for good.
    var deltaUnreachableIds: Set<String> = emptySet()

    // Of those, the ones below a folder outside the drive root (DeltaPage.outsideRootIds), and those top-level folders.
    var deltaOutsideRootIds: Set<String> = emptySet()
    var deltaOutsideRootFolders: Set<String> = emptySet()

    // The entries delta() could not read (DeltaPage.skippedPaths, archive#1234): named in the page, so a
    // test can pin that the engine persists them for the status.
    var deltaSkippedPaths: List<String> = emptyList()

    // A provider whose full listing resolves the scope roots before it lists them (Internxt's scoped walk): a root
    // without a live folder fails the listing, unless the engine named it in ScanContext.creatableRoots.
    var walksScopeRoots = false

    // archive#422: stands in for a provider whose delta() lists the whole tree on every call and
    // never sends tombstones (localfs).
    var deltaFullListing = false
    override val deltaIsFullListing: Boolean get() = deltaFullListing

    // Resumable-scan instrumentation: captures the ScanContext the engine
    // passed in (resume_marker, # of resumedItems) so tests can verify
    // start-from-scratch vs resume behavior.
    var lastScanContext: org.krost.unidrive.ScanContext? = null
        private set

    // Optional per-page persistence simulation: if set, delta() pushes
    // each "page" through the staging callback before returning, so a
    // test can assert what landed in the staging slice.
    var stagedPages: List<Pair<List<CloudItem>, String>> = emptyList()

    // Mid-scan-crash simulator: run the stagedPages persistPage loop,
    // THEN throw, mimicking a daemon that persisted partial pages before
    // the next API call failed.
    var persistThenFail: Boolean = false

    /** The rows [org.krost.unidrive.ScanContext.resumedItems] held when the last delta() began. */
    var lastResumedItems: List<CloudItem> = emptyList()

    override suspend fun delta(
        cursor: String?,
        onPageProgress: ((itemsSoFar: Int) -> Unit)?,
        scanContext: org.krost.unidrive.ScanContext?,
    ): DeltaPage {
        deltaCalls++
        deltaCursorArguments.add(cursor)
        lastScanContext = scanContext
        // The resumed rows are a lazy view of the staging, which the engine clears when the pass completes: read them now.
        lastResumedItems = scanContext?.resumedItems?.toList().orEmpty()
        duringDelta?.invoke()
        suspendDuringDelta?.invoke()
        if (deltaThrowExpiredOnResumedCursor && cursor != null) {
            deltaThrowExpiredOnResumedCursor = false // self-clearing; recovery pass uses cursor=null
            throw org.krost.unidrive.DeltaCursorExpiredException("410 Gone — delta token is too old (test)")
        }
        if (deltaFailCount > 0) {
            deltaFailCount--
            throw ProviderException("Network timeout on delta")
        }
        if (walksScopeRoots && cursor == null && scanContext != null) {
            for (root in scanContext.scopeRoots) {
                if (isLiveFolder(root) || root in scanContext.creatableRoots) continue
                throw ProviderException("sync_path '$root' not found on the remote: no folder '${root.substringAfterLast('/')}'")
            }
        }
        // Drive the engine's persistPage callback so a test can pin that
        // staged rows land in scan_staging.
        if (scanContext != null) {
            for ((page, marker) in stagedPages) {
                scanContext.persistPage(page, marker)
            }
        }
        if (persistThenFail) {
            throw ProviderException("Simulated mid-scan crash after partial persistence")
        }
        if (deltaPages.isNotEmpty()) {
            val idx = deltaPageIndex.coerceAtMost(deltaPages.size - 1)
            deltaPageIndex = (deltaPageIndex + 1).coerceAtMost(deltaPages.size)
            val (items, pageCursor) = deltaPages[idx]
            return DeltaPage(
                items = items,
                cursor = pageCursor,
                hasMore = idx < deltaPages.size - 1,
                complete = deltaComplete,
                unreachableIds = deltaUnreachableIds,
                outsideRootIds = deltaOutsideRootIds,
                outsideRootFolders = deltaOutsideRootFolders,
                skippedPaths = deltaSkippedPaths,
            )
        }
        return DeltaPage(
            items = deltaItems,
            cursor = deltaCursor,
            hasMore = false,
            complete = deltaComplete,
            unreachableIds = deltaUnreachableIds,
            outsideRootIds = deltaOutsideRootIds,
            outsideRootFolders = deltaOutsideRootFolders,
            skippedPaths = deltaSkippedPaths,
        )
    }

    override suspend fun quota() = QuotaInfo(total = 1000, used = 100, remaining = 900)

    val remoteIdExists = mutableMapOf<String, Boolean>()

    override suspend fun verifyItemExists(remoteId: String): org.krost.unidrive.CapabilityResult<Boolean> =
        org.krost.unidrive.CapabilityResult
            .Success(remoteIdExists[remoteId] ?: true)

    // Captured callback from registerRemoteWakeListener — tests fire it
    // directly to simulate the provider observing remote events.
    var registeredRemoteChangeCallback: (() -> Unit)? = null

    override suspend fun onRemoteChangeHint(callback: () -> Unit) {
        registeredRemoteChangeCallback = callback
    }

    // `internxt_strict_names` stand-ins: the mode `daemon.status` reports, and the paths whose name the provider's
    // own clients would not accept (CloudProvider.existingNameIssue) — answered before anything is materialised.
    override var strictNameMode: Boolean? = null
    val existingNameIssues = mutableMapOf<String, String>()

    override fun existingNameIssue(path: String): String? = existingNameIssues[path]
}
