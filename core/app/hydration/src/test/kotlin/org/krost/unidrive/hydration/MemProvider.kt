package org.krost.unidrive.hydration

import kotlinx.coroutines.CompletableDeferred
import org.krost.unidrive.Capability
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DeltaPage
import org.krost.unidrive.QuotaInfo
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant

/** An in-memory remote: a flat folder whose full listing is the delta. */
internal open class MemProvider : CloudProvider {
    override val allowsDuplicateNames = false
    override val id = "mem"
    override val displayName = "Mem"
    override var isAuthenticated = true
    val remote = linkedMapOf<String, ByteArray>()
    val items = linkedMapOf<String, CloudItem>()
    val deleted = mutableListOf<String>()
    val downloads = mutableListOf<String>()
    private var version = 0

    // When set, upload() suspends here before storing anything: holds a background upload in its slot.
    @Volatile var uploadGate: CompletableDeferred<Unit>? = null

    // When set, delta() suspends here: a full scan that has not finished (the first scan of a big drive).
    @Volatile var deltaGate: CompletableDeferred<Unit>? = null

    // When set, download() signals downloadReached and suspends on downloadRelease before writing: holds a
    // hydration's download mid-transfer, with the path's hydration lock held.
    @Volatile var downloadReached: CompletableDeferred<Unit>? = null
    @Volatile var downloadRelease: CompletableDeferred<Unit>? = null

    // When set, runs before anything is written, with the download's number (1 for the first) and its destination: a
    // provider that streams into a staging file of its own and stalls (gkrost/unidrive-cli#508).
    @Volatile var downloadAttempt: (suspend (Int, Path) -> Unit)? = null

    // When set, runs on the written staging file before download() returns (e.g. to pin its modification time).
    @Volatile var downloadWritten: ((Path) -> Unit)? = null

    // When set, an upload into a folder the remote does not hold is refused as a gone parent, as a path-walking provider does.
    @Volatile var requireParents = false

    // When set, every upload attempt is counted and fails with it.
    @Volatile var uploadFailure: Exception? = null
    val uploadAttempts = java.util.concurrent.atomic.AtomicInteger()

    // The ifMatchETag of every upload, in order; with [enforceIfMatch] a replace whose token is not the item's hash is refused.
    val uploadIfMatch = java.util.concurrent.CopyOnWriteArrayList<String?>()
    @Volatile var enforceIfMatch = false

    // When set, an upload that creates a new item (no existing remote id) suspends here first.
    @Volatile var uploadGateForCreates: CompletableDeferred<Unit>? = null

    // When set, delete() signals deleteReached and suspends on deleteRelease before deleting: holds a provider delete.
    @Volatile var deleteReached: CompletableDeferred<Unit>? = null
    @Volatile var deleteRelease: CompletableDeferred<Unit>? = null

    // The folders listChildren was asked for, in order; and what it answers instead of the folder's children, or throws.
    val listCalls = java.util.concurrent.CopyOnWriteArrayList<String>()
    @Volatile var listFailure: Exception? = null
    @Volatile var listOverride: List<CloudItem>? = null

    // When set, upload() suspends here with the file's bytes read and nothing stored: a transfer a rename can overtake.
    @Volatile var uploadBytesReadGate: CompletableDeferred<Unit>? = null

    // When set, an upload lands beside the item under this name and says so: the provider kept both versions.
    @Volatile var keepsBothAs: String? = null

    // When set, an upload answers a version of its own beside the hash, as S3 answers the ETag.
    @Volatile var uploadsNameVersion = false

    /** A file that already exists on the remote with a fixed modified time (what an enumeration reports). */
    fun seed(
        path: String,
        bytes: ByteArray,
        modified: Instant = Instant.parse("2026-03-28T12:00:00Z"),
    ) {
        remote[path] = bytes
        items[path] =
            CloudItem(
                id = "id-$path",
                name = path.substringAfterLast("/"),
                path = path,
                size = bytes.size.toLong(),
                isFolder = false,
                modified = modified,
                created = modified,
                hash = "h-$path",
                mimeType = null,
            )
    }

    /** A folder that already exists on the remote. */
    fun seedFolder(path: String) {
        items[path] =
            CloudItem(
                id = "id-$path",
                name = path.substringAfterLast("/"),
                path = path,
                size = 0,
                isFolder = true,
                modified = Instant.parse("2026-03-28T12:00:00Z"),
                created = Instant.parse("2026-03-28T12:00:00Z"),
                hash = null,
                mimeType = null,
            )
    }

    // Every hashAlgorithm() call: the mount asks once per content-hash proof of a cache copy (gkrost/unidrive-cli#746 finding 8).
    val hashAlgorithmAsks = java.util.concurrent.atomic.AtomicInteger()

    override fun hashAlgorithm(): org.krost.unidrive.HashAlgorithm? {
        hashAlgorithmAsks.incrementAndGet()
        return null
    }

    override fun capabilities(): Set<Capability> = setOf(Capability.Delta)

    override suspend fun authenticate() {}

    // The direct children of [path]: an item whose parent folder is [path] (the fake used to answer every item for any path).
    override suspend fun listChildren(path: String): List<CloudItem> {
        listCalls += path
        listFailure?.let { throw it }
        listOverride?.let { return it }
        val parent = path.trimEnd('/')
        return items.values.filter { it.path.substringBeforeLast('/') == parent }
    }

    override suspend fun getMetadata(path: String): CloudItem {
        metadataFailure?.let { throw it }
        return items[path] ?: throw org.krost.unidrive.ProviderException("Item not found: $path")
    }

    override suspend fun download(remotePath: String, destination: Path): Long {
        downloads += remotePath
        downloadReached?.complete(Unit)
        downloadRelease?.await()
        downloadAttempt?.invoke(downloads.size, destination)
        Files.createDirectories(destination.parent)
        Files.write(destination, remote.getValue(remotePath))
        downloadWritten?.invoke(destination)
        return remote.getValue(remotePath).size.toLong()
    }

    override suspend fun downloadById(remoteId: String, remotePath: String, destination: Path): Long = download(remotePath, destination)

    // gkrost/unidrive-cli#392: when set, a download answers this receipt for the file it staged (a provider that hashes the
    // plaintext while it writes it); unset, the plain receipt of the CloudProvider default.
    @Volatile var receiptFor: ((remotePath: String, staged: Path) -> org.krost.unidrive.DownloadReceipt)? = null

    override suspend fun downloadWithHash(
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): org.krost.unidrive.DownloadReceipt {
        val bytes = download(remotePath, destination)
        return receiptFor?.invoke(remotePath, destination) ?: org.krost.unidrive.DownloadReceipt(bytes)
    }

    override suspend fun downloadByIdWithHash(
        remoteId: String,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long?,
    ): org.krost.unidrive.DownloadReceipt = downloadWithHash(remotePath, destination, targetMtimeMillis)

    override suspend fun upload(
        localPath: Path,
        remotePath: String,
        existingRemoteId: String?,
        ifMatchETag: String?,
        onProgress: ((Long, Long) -> Unit)?,
    ): CloudItem {
        uploadGate?.await()
        if (existingRemoteId == null) uploadGateForCreates?.await()
        uploadAttempts.incrementAndGet()
        uploadFailure?.let { throw it }
        uploadIfMatch += ifMatchETag
        val stale = ifMatchETag != null && items[remotePath]?.hash != ifMatchETag
        if (enforceIfMatch && existingRemoteId != null && stale) {
            throw org.krost.unidrive.RemoteConflictException("precondition failed: $remotePath moved on")
        }
        val parent = remotePath.substringBeforeLast('/')
        if (requireParents && parent.isNotEmpty() && items[parent]?.isFolder != true) {
            throw org.krost.unidrive.ParentGoneException("parent folder not found: $parent", parent)
        }
        val bytes = Files.readAllBytes(localPath)
        uploadBytesReadGate?.await()
        val landsAt = keepsBothAs ?: remotePath
        remote[landsAt] = bytes
        version++
        val at = Instant.parse("2026-03-28T12:00:00Z").plusSeconds(version.toLong())
        return CloudItem(
            id = existingRemoteId?.takeIf { keepIdsOnMove && keepsBothAs == null } ?: "id-$landsAt",
            name = landsAt.substringAfterLast("/"),
            path = landsAt,
            size = bytes.size.toLong(),
            isFolder = false,
            modified = at,
            created = at,
            hash = "v$version",
            mimeType = null,
            version = "etag-$version".takeIf { uploadsNameVersion },
            keptBoth = keepsBothAs != null,
        ).also { items[landsAt] = it }
    }

    // When set, getMetadata() throws it: the ghost probe of unlink and rename (mount.ghostItemOrNull) fails.
    @Volatile var metadataFailure: Exception? = null

    // When set, delete() throws it.
    @Volatile var deleteFailure: Exception? = null

    override suspend fun delete(remotePath: String, ifMatchETag: String?) {
        deleteFailure?.let { throw it }
        deleteReached?.complete(Unit)
        deleteRelease?.await()
        deleted += remotePath
        remote.remove(remotePath)
        items.remove(remotePath)
    }

    // When set, a delete by id goes by the key the id names, as S3's does (its id is the object's key), not by the path.
    @Volatile var deleteByKeyId = false

    override suspend fun deleteById(remoteId: String, remotePath: String) {
        delete(if (deleteByKeyId) remoteId.removePrefix("id-") else remotePath)
    }

    // When set, createFolder throws it.
    @Volatile var createFolderFailure: Exception? = null

    // Every createFolder call, in order, recorded on entry (before any gate).
    val createdFolders = java.util.concurrent.CopyOnWriteArrayList<String>()

    // When set, createFolder signals createFolderReached and suspends on createFolderRelease before making the folder.
    @Volatile var createFolderReached: CompletableDeferred<Unit>? = null
    @Volatile var createFolderRelease: CompletableDeferred<Unit>? = null

    override suspend fun createFolder(path: String): CloudItem {
        createdFolders += path
        createFolderReached?.complete(Unit)
        createFolderRelease?.await()
        createFolderFailure?.let { throw it }
        val at = java.time.Instant.parse("2026-03-28T12:00:00Z")
        val item =
            CloudItem(
                id = "id-$path",
                name = path.substringAfterLast('/'),
                path = path,
                size = 0,
                isFolder = true,
                modified = at,
                created = at,
                hash = null,
                mimeType = null,
            )
        items[path] = item
        return item
    }

    // When set, move throws it.
    @Volatile var moveFailure: Exception? = null

    // When set, the moved item as the drive then lists it, and as the move answers it (S3: a copy gets its own ETag; the HEAD
    // after it can name an MD5 that a listing does not).
    @Volatile var moveLanded: ((CloudItem) -> Pair<CloudItem, CloudItem>)? = null

    // When set, a move and a replace keep every id (OneDrive, Internxt); unset, an item takes its new path's id, as S3 keys it.
    @Volatile var keepIdsOnMove = false

    // When set, the daemon stops right after the cloud moved the item: the call never returns.
    @Volatile var stopAfterMove = false

    // The ifMatchETag of every move, in order. A file whose version is another one is not moved, as S3's conditional copy refuses it.
    val moveIfMatch = java.util.concurrent.CopyOnWriteArrayList<String?>()

    // When set, runs as a move arrives, before it looks at the source: another device's write in that window.
    @Volatile var beforeMove: ((fromPath: String) -> Unit)? = null

    override suspend fun move(fromPath: String, toPath: String, ifMatchETag: String?): CloudItem {
        moveFailure?.let { throw it }
        beforeMove?.invoke(fromPath)
        moveIfMatch += ifMatchETag
        if (ifMatchETag != null && items[fromPath]?.version != ifMatchETag) {
            throw org.krost.unidrive.RemoteConflictException("precondition failed: $fromPath moved on")
        }
        if (items[fromPath]?.isFolder == true) return moveFolder(fromPath, toPath)
        val bytes = remote.remove(fromPath) ?: error("not found: $fromPath")
        val item = items.remove(fromPath) ?: error("not found: $fromPath")
        remote[toPath] = bytes
        version++
        val moved = item.copy(id = if (keepIdsOnMove) item.id else "id-$toPath", name = toPath.substringAfterLast("/"), path = toPath)
        val (listed, answered) = moveLanded?.invoke(moved) ?: (moved to moved)
        items[toPath] = listed
        if (stopAfterMove) throw kotlinx.coroutines.CancellationException("the daemon stopped after the cloud moved $fromPath")
        return answered
    }

    // A folder moves with every item below it, as S3 moves a prefix key by key.
    private fun moveFolder(fromPath: String, toPath: String): CloudItem {
        for (path in items.keys.filter { it == fromPath || it.startsWith("$fromPath/") }) {
            val dest = toPath + path.removePrefix(fromPath)
            val item = items.remove(path)!!
            items[dest] = item.copy(id = if (keepIdsOnMove) item.id else "id-$dest", name = dest.substringAfterLast('/'), path = dest)
            remote.remove(path)?.let { remote[dest] = it }
        }
        version++
        if (stopAfterMove) throw kotlinx.coroutines.CancellationException("the daemon stopped after the cloud moved $fromPath")
        return items.getValue(toPath)
    }

    override suspend fun delta(cursor: String?, onPageProgress: ((Int) -> Unit)?, scanContext: org.krost.unidrive.ScanContext?): DeltaPage {
        deltaGate?.await()
        return DeltaPage(items = items.values.toList(), cursor = "cursor", hasMore = false)
    }

    override suspend fun quota(): QuotaInfo = QuotaInfo(total = 0L, used = 0L, remaining = 0L)
}
