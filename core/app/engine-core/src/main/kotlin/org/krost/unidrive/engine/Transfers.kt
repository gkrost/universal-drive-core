package org.krost.unidrive.engine

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withContext
import org.krost.unidrive.CloudItem
import org.krost.unidrive.CloudProvider
import org.krost.unidrive.DownloadReceipt
import org.krost.unidrive.HashAlgorithm
import org.krost.unidrive.PlaintextDigestUnused
import org.krost.unidrive.RemoteContentRefusedDownloadException
import org.krost.unidrive.sync.HashVerifier
import org.krost.unidrive.sync.model.SyncEntry
import org.krost.unidrive.sync.model.UploadDigest
import org.slf4j.Logger
import java.nio.file.Files
import java.nio.file.Path
import kotlin.coroutines.EmptyCoroutineContext

/** Shared transfer bookkeeping for the mirror pass and mount operations. */
object Transfers {
    // Seeds the provider's in-memory stored-object hint from state.db to skip a metadata call after restart.
    private fun seedStoredObject(
        provider: CloudProvider,
        item: CloudItem,
    ) {
        if (item.id.isNotEmpty()) provider.seedStoredObject(item.id, item.storedObject)
    }

    /** Downloads [item] to [destination], addressing by id when available. */
    suspend fun downloadByIdOrPath(
        provider: CloudProvider,
        item: CloudItem,
        remotePath: String,
        destination: Path,
    ): Long =
        if (item.id.isNotEmpty()) {
            seedStoredObject(provider, item)
            provider.downloadById(item.id, remotePath, destination)
        } else {
            provider.download(remotePath, destination)
        }

    /** Downloads while allowing the provider to return a hash of the plaintext it staged. */
    @Suppress("TooGenericExceptionCaught")
    suspend fun downloadByIdOrPathWithHash(
        provider: CloudProvider,
        item: CloudItem,
        remotePath: String,
        destination: Path,
        targetMtimeMillis: Long? = null,
        tally: FileEventTally? = null,
        retryHistory: FileEventTally? = tally,
    ): DownloadReceipt {
        val eventPath = item.path
        val started = System.nanoTime()
        FileEvents.event(FileEvents.Phase.DOWNLOAD_START, eventPath, bytes = item.size, tally = tally)
        // Skip plaintext hashing when the provider supplies a content hash.
        val digest = if (provider.hashAlgorithm() != null && !item.hash.isNullOrEmpty()) PlaintextDigestUnused else EmptyCoroutineContext
        try {
            val receipt = withContext(digest) {
                if (item.id.isNotEmpty()) {
                    seedStoredObject(provider, item)
                    provider.downloadByIdWithHash(item.id, remotePath, destination, targetMtimeMillis)
                } else {
                    provider.downloadWithHash(remotePath, destination, targetMtimeMillis)
                }
            }
            FileEvents.event(FileEvents.Phase.DOWNLOAD_DONE, eventPath, bytes = receipt.bytesWritten,
                ms = (System.nanoTime() - started) / 1_000_000, retries = retryHistory?.attemptsFailed(eventPath), tally = tally)
            retryHistory?.noteSuccess(eventPath)
            return receipt
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            retryHistory?.noteFailure(eventPath)
            FileEvents.event(FileEvents.Phase.DOWNLOAD_FAILED, eventPath, ms = (System.nanoTime() - started) / 1_000_000,
                retries = retryHistory?.attemptsFailed(eventPath), tally = tally, extra = listOf("error" to e.javaClass.simpleName))
            throw e
        }
    }

    /** Returns `(mtime, size)` of [local], or null if unreadable. */
    fun statBeforeUpload(local: Path): Pair<Long, Long>? =
        try {
            Files.getLastModifiedTime(local).toMillis() to Files.size(local)
        } catch (e: java.io.IOException) {
            null
        }

    /**
     * Records the SHA-256 of [local] as `localHash` when the item has no remote content hash,
     * keeping it only if mtime and size still match [stats]. Uses [precomputedSha256] when supplied.
     */
    fun withLocalHash(
        entry: SyncEntry,
        local: Path,
        stats: Pair<Long, Long>,
        algorithm: HashAlgorithm?,
        log: Logger,
        precomputedSha256: String? = null,
        onHashed: ((fromProvider: Boolean, ms: Long) -> Unit)? = null,
    ): SyncEntry {
        if ((algorithm != null && !entry.remoteHash.isNullOrEmpty()) || entry.isFolder) return entry
        val (mtime, size) = stats
        return try {
            val startedNs = System.nanoTime()
            val hash = precomputedSha256 ?: HashVerifier.computeSha256Hex(local)
            val readMs = if (precomputedSha256 == null) (System.nanoTime() - startedNs) / 1_000_000 else 0L
            if (Files.getLastModifiedTime(local).toMillis() == mtime && Files.size(local) == size) {
                onHashed?.invoke(precomputedSha256 != null, readMs)
                entry.copy(localHash = hash)
            } else {
                entry.copy(localHash = null)
            }
        } catch (e: java.io.IOException) {
            log.debug("#396: cannot hash {} for the local-hash column: {}", entry.path, e.message)
            entry.copy(localHash = null)
        }
    }

    /**
     * Records [withLocalHash] against pre-upload [sent] stats so writes during a long upload
     * are not absorbed as unchanged touches. Also populates `uploadDigest` when [algorithm] is null.
     */
    fun withSentHash(
        entry: SyncEntry,
        local: Path,
        sent: Pair<Long, Long>?,
        algorithm: HashAlgorithm?,
        log: Logger,
        sentSha256: String? = null,
        onHashed: ((fromProvider: Boolean, ms: Long) -> Unit)? = null,
    ): SyncEntry {
        if (sent == null) return entry.copy(localHash = null, uploadDigest = null)
        val hashed = withLocalHash(entry, local, sent, algorithm, log, sentSha256, onHashed)
        val digest = hashed.localHash?.takeIf { algorithm == null && !hashed.isFolder }?.let { UploadDigest(it, hashed.remoteVersionKey) }
        return hashed.copy(uploadDigest = digest)
    }

    /**
     * Returns a refusal when a provider without a content hash ([algorithm] null) returns plaintext
     * differing from the [digest] this machine recorded when uploading [readKey]; null otherwise.
     */
    fun uploadDigestRefusal(
        path: String,
        digest: UploadDigest?,
        readKey: String,
        receipt: DownloadReceipt,
        algorithm: HashAlgorithm?,
    ): RemoteContentRefusedDownloadException? {
        if (algorithm != null || digest == null || digest.versionKey != readKey) return null
        val read = receipt.plaintextSha256 ?: return null
        if (read.equals(digest.sha256, ignoreCase = true)) return null
        return RemoteContentRefusedDownloadException(
            "$path is not the content this machine uploaded for that version: SHA-256 $read, uploaded ${digest.sha256}",
            reason = UPLOAD_DIGEST_MISMATCH,
        )
    }

    const val UPLOAD_DIGEST_MISMATCH = "not the uploaded content"

    /** Version key from [receipt] when it names one, else from [item]. */
    fun readVersionKey(
        item: CloudItem,
        receipt: DownloadReceipt,
    ): String {
        val named = receipt.itemHash != null || receipt.itemVersion != null
        return if (named) {
            UploadDigest.keyOf(item.id, receipt.itemHash, receipt.itemVersion, item.size, receipt.itemModified ?: item.modified)
        } else {
            UploadDigest.keyOf(item.id, item.hash, item.version, item.size, item.modified)
        }
    }
}
