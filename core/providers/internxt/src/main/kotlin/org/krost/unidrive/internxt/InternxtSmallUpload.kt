package org.krost.unidrive.internxt

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import org.krost.unidrive.ProviderException
import org.krost.unidrive.UploadSource
import org.krost.unidrive.engine.FileEvents
import org.krost.unidrive.internxt.model.BucketEntry
import org.krost.unidrive.io.LogPath
import org.krost.unidrive.io.withLocalIoRetry
import org.krost.unidrive.nameAndStatus
import java.io.IOException
import java.io.InputStream
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.HexFormat
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Cipher

/*
 * The small-file upload path. The staged path encrypts to `<tombstoneDir>/<hash>.enc`, PUTs from there and rewrites the
 * resume sidecar five times (each an owner-only temp file, a DACL round trip on Windows, `force(true)`, a rename). For a
 * small file that costs more than re-reading and re-sending it, so a cold upload up to [SMALL_UPLOAD_MAX_BYTES] reads
 * its source once and streams it, encrypted, into the presigned PUT:
 *
 * - One pass gives the plaintext SHA-256 (`sentSha256` and the record's fingerprint), the AES-256-CTR ciphertext and its
 *   SHA-256 (the finish's shard hash) ([EncryptPassStream]). CTR keeps the length, so Content-Length is known.
 * - No `.enc`, no staging-space check, no fingerprint pass before the upload.
 *
 * The sidecars of the staged path:
 *
 * 1. ENCRYPTING and 2. PUT_PENDING after the encrypt: dropped, there is no `.enc`; a retry draws fresh index bytes.
 * 3. PUT_PENDING with the shard session: dropped. Every PUT attempt starts its own session, as it sends new ciphertext:
 *    reusing the earlier URL could let a first PUT that landed late leave the shard holding ciphertext the finished
 *    index does not decrypt. An abandoned start without a finish is never made a file and no Drive row names it.
 * 4. PUT_DONE: kept in memory only, so a failed finish is retried without a second PUT. A crash between PUT and finish
 *    sends the file again under new index bytes.
 * 5. FINISH_DONE with the bucket entry id: KEPT, written once, durably. It makes the Drive create idempotent: a create
 *    whose answer was lost is retried with the same entry, so its 409 is resolved by fileId equality, never by a
 *    download or a conflict copy. A power loss between finish and create must not lose it (a failed write is still
 *    tolerated). Its resume needs no ciphertext ([finishedWithoutCiphertext]); only that record shape skips the `.enc`
 *    check.
 * 6. The keep_overwritten archive marker is recorded as before, on top of record 5.
 *
 * Key and IV: CTR must never encrypt two different plaintexts under one key and IV. The staged path guarantees it by
 * re-sending the pinned `.enc`. This path never pins: every PUT draws its own index bytes (so its own key and IV), and
 * the body refuses to be written twice ([EncryptPassStream] is read once; Ktor's OkHttp body is one-shot and the client
 * does not re-send bodies, see UnidriveHttpClient). The index finished is that of the PUT that landed.
 *
 * A source that changes size during the pass fails before the last ciphertext block is handed out, so the server never
 * holds a complete object of it, and no finish follows.
 */

/**
 * Below 16 MiB the per-file cost of staging and sidecars (25-50 ms, measured) outweighs the per-MB cost (38 ms/MB); above
 * it a failed PUT costs a whole re-send, which the staged path saves. Far below the smallest multipart cutoff
 * ([InternxtConfig.MIN_UPLOAD_CUTOFF_MB]), so always one PUT.
 */
internal const val SMALL_UPLOAD_MAX_BYTES: Long = 16L * 1024 * 1024

// The staged pass's block size, never more than the file.
private const val PASS_BLOCK_BYTES: Long = 256L * 1024

/**
 * The record written once a small upload's finish answered: a resume goes to the Drive create with
 * [UploadTombstone.bridgeFileId] and needs no staged ciphertext, as there never was one.
 */
internal fun UploadTombstone.finishedWithoutCiphertext(): Boolean =
    stage == UploadTombstone.Stage.FINISH_DONE && bridgeFileId != null && shardUuid != null && multipart == null &&
        hashHex != null && encryptedSize == localSize && localSize in 1..SMALL_UPLOAD_MAX_BYTES

/** [UploadTombstoneStore.contentFingerprint] of [source]; a file that vanished takes the record of [pathHash] with it. */
internal suspend fun UploadTombstoneStore.contentFingerprintOrDiscard(
    source: UploadSource,
    pathHash: String,
): String = readOrDiscard(pathHash) { withContext(Dispatchers.IO) { withLocalIoRetry { UploadTombstoneStore.contentFingerprint(source) } } }

/** [read] of a source; a source that vanished (NoSuchFileException) takes the record of [pathHash] with it. */
internal suspend fun <T> UploadTombstoneStore.readOrDiscard(
    pathHash: String,
    read: suspend () -> T,
): T =
    try {
        read()
    } catch (e: java.nio.file.NoSuchFileException) {
        withContext(Dispatchers.IO) { discard(pathHash) }
        throw e
    }

/** One small-file upload. [record] is in memory only until the finish; [indexBytes] are the first PUT's. */
internal class SmallUploadJob(
    val record: UploadTombstone,
    val source: UploadSource,
    val remotePath: String,
    val indexBytes: ByteArray,
    val bucketKey: ByteArray,
    val startedAt: java.time.Instant,
    val pathHash: String,
    val onProgress: ((Long, Long) -> Unit)?,
    val sourceSha256: AtomicReference<String?>,
)

/** The bridge half of a small-file upload: start, one streamed PUT, finish; then sidecar 5. */
internal class InternxtSmallUpload(
    private val api: InternxtApiService,
    private val crypto: InternxtCrypto,
    private val random: SecureRandom,
    private val store: () -> UploadTombstoneStore,
    private val retry: suspend (onMissingUploadSession: suspend () -> Unit, op: suspend () -> BucketEntry) -> BucketEntry,
) {
    private val log = org.slf4j.LoggerFactory.getLogger(InternxtSmallUpload::class.java)

    private class Session(val shardUuid: String, val url: String)

    private class Landed(val indexHex: String, val cipherSha256: String, val plainSha256: String, val shardUuid: String)

        /** The bucket entry and the record written for it (sidecar 5). */
    suspend fun entry(job: SmallUploadJob): Pair<BucketEntry, UploadTombstone> {
        val base = job.record
        var firstIndex: ByteArray? = job.indexBytes
        var landed: Landed? = null
                // Opened before the ladder: a vanished file fails at once instead of being retried like a broken connection.
        var firstInput: InputStream? = openSource(job)
        val entry =
            try {
                retry({
                                        // A finish-409 whose reconcile found nothing: forget the PUT, the one recovery sends the file again.
                    landed = null
                }) {
                    val put =
                        landed ?: run {
                                                        // Always a session of its own: the attempt sends new ciphertext, and reusing the earlier URL
                                                        // could let a late first PUT leave the shard with ciphertext the finished index cannot decrypt.
                            val s = start(base, job.remotePath)
                            val index = firstIndex ?: ByteArray(32).also(random::nextBytes)
                            firstIndex = null // every later PUT re-reads the source, so it gets its own key and IV
                            val input = firstInput ?: openSource(job)
                            firstInput = null
                            put(job, s, index, input).also { landed = it }
                        }
                    commitWithRetry(
                        api = api,
                        bucket = base.bucket,
                        folderUuid = base.folderUuid,
                        plainName = base.plainName,
                        ext = base.ext,
                        fileSize = base.localSize,
                        encryptedSize = base.localSize,
                        indexHex = put.indexHex,
                        hashHex = put.cipherSha256,
                        shardUuid = put.shardUuid,
                        startedAt = job.startedAt,
                    )
                }
            } finally {
                firstInput?.let { unused -> withContext(NonCancellable + Dispatchers.IO) { runCatching { unused.close() } } }
            }
        val put = checkNotNull(landed) { "a finished small upload without a landed PUT" }
        job.sourceSha256.set(put.plainSha256)
        val record =
            base.copy(
                stage = UploadTombstone.Stage.FINISH_DONE,
                indexBytesHex = put.indexHex,
                shardUuid = put.shardUuid,
                encryptedSize = base.localSize,
                hashHex = put.cipherSha256,
                contentFingerprintHex = put.plainSha256,
                bridgeFileId = entry.id,
                tombstoneWrittenAtMillis = System.currentTimeMillis(),
            )
                // Sidecar 5. The commit is done: a failed write must not fail the upload, the record only serves a later attempt.
        try {
            withContext(Dispatchers.IO) { store().write(job.pathHash, record) }
        } catch (e: IOException) {
            LogPath.warn(
                log,
                "could not record the finished commit of {} ({}: {}); continuing, the upload does not depend on it",
                LogPath.hashed(job.remotePath),
                e.nameAndStatus(),
                LogPath.atDebug(e.message),
            )
        }
        return entry to record
    }

    private suspend fun start(
        base: UploadTombstone,
        remotePath: String,
    ): Session {
        val descriptor = api.startUpload(base.bucket, base.localSize).uploads.firstOrNull() ?: throw ProviderException("No upload URL returned for $remotePath")
        val url = descriptor.url ?: throw ProviderException("Upload descriptor has no URL for $remotePath")
        return Session(descriptor.uuid, url)
    }

    private suspend fun openSource(job: SmallUploadJob): InputStream = withContext(Dispatchers.IO) { withLocalIoRetry { job.source.open(0) } }

        // One PUT of [input] (closed here), encrypted under [index] while the body streams.
    @Suppress("TooGenericExceptionCaught", "ThrowsCount") // whatever the transport raises, a failure of the source itself is the one that counts
    private suspend fun put(
        job: SmallUploadJob,
        session: Session,
        index: ByteArray,
        input: InputStream,
    ): Landed {
        val size = job.record.localSize
        val cipher = crypto.createContentEncryptCipher(crypto.deriveFileKey(job.bucketKey, index), index.copyOfRange(0, 16))
        val started = System.nanoTime()
        val pass = EncryptPassStream(input, cipher, size, job.remotePath)
        try {
            api.putEncryptedShardFromFile(
                session.url,
                store().ciphertextPath(job.pathHash), // named in a failure only: the body is [pass], nothing is staged
                size,
                onBytesSent = { sent -> job.onProgress?.invoke(sent.coerceIn(0L, size - 1), size) },
                open = pass::handOut,
            )
            pass.requireSent()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val own = pass.failure ?: throw e // the transport's failure: the ladder decides; a failure of the source replaces it
            FileEvents.event(FileEvents.Phase.ENCRYPT_FAILED, job.remotePath, ms = (System.nanoTime() - started) / 1_000_000,
                extra = listOf("error" to own.javaClass.simpleName))
            throw own
        } finally {
            withContext(NonCancellable + Dispatchers.IO) { runCatching { input.close() } }
        }
        job.onProgress?.invoke(size, size)
        val elapsed = (System.nanoTime() - started) / 1_000_000
        FileEvents.event(FileEvents.Phase.SOURCE_READ, job.remotePath, bytes = size, ms = elapsed, extra = listOf("via" to "encrypt"))
        FileEvents.event(FileEvents.Phase.ENCRYPT_DONE, job.remotePath, bytes = size, ms = elapsed)
        return Landed(HexFormat.of().formatHex(index), pass.cipherSha256Hex(), pass.plainSha256Hex(), session.shardUuid)
    }
}

/**
 * The ciphertext of [plain] under [cipher] (AES-CTR: same length), read once, both sides hashed as they pass. The source
 * must hold exactly [length] bytes; a shorter or longer one fails before the last block is handed out, so a body of a
 * file that changed size is never complete. The first failure is kept in [failure], to tell it from the transport's.
 */
internal class EncryptPassStream(
    private val plain: InputStream,
    private val cipher: Cipher,
    private val length: Long,
    private val what: String,
) : InputStream() {
    private val plainDigest = MessageDigest.getInstance("SHA-256")
    private val cipherDigest = MessageDigest.getInstance("SHA-256")
    private val block = minOf(PASS_BLOCK_BYTES, length).toInt().coerceAtLeast(1)
    private val inBuf = ByteArray(block)
    private val outBuf = ByteArray(cipher.getOutputSize(block))
    private var pos = 0
    private var limit = 0
    private var consumed = 0L
    private var done = false
    private val handedOut = AtomicBoolean(false)

    @Volatile
    var failure: Exception? = null
        private set

        /** Every ciphertext byte was handed out. */
    val complete: Boolean get() = done && pos == limit

        /**
     * This stream as a request body, once: a replay would encrypt the source again under the same key and IV, and the
     * source may have changed in between.
     */
    fun handOut(): InputStream {
        if (!handedOut.compareAndSet(false, true)) throw IOException("the encrypted body of $what is not written twice under one key")
        return this
    }

        /** A request answered without reading the whole body cannot have stored this ciphertext. */
    fun requireSent() {
        if (!complete) throw IOException("the shard PUT of $what answered before its body was read")
    }

    fun plainSha256Hex(): String = digestHex(plainDigest)

    fun cipherSha256Hex(): String = digestHex(cipherDigest)

    override fun read(): Int {
        val one = ByteArray(1)
        return if (read(one, 0, 1) < 0) -1 else one[0].toInt() and 0xff
    }

    override fun read(
        b: ByteArray,
        off: Int,
        len: Int,
    ): Int {
        if (len == 0) return 0
        while (pos == limit) {
            if (done) return -1
            fill()
        }
        val n = minOf(len, limit - pos)
        System.arraycopy(outBuf, pos, b, off, n)
        pos += n
        return n
    }

    override fun close() = plain.close()

    @Suppress("TooGenericExceptionCaught") // recorded and rethrown unchanged
    private fun fill() {
        try {
            val want = minOf(block.toLong(), length - consumed).toInt()
            val n = plain.readNBytes(inBuf, 0, want)
            consumed += n
            val last = consumed == length
                        // Before the block is handed out: a source that ends early or holds more than it was sized with.
            val changed =
                when {
                    n < want -> "$length bytes when sized, $consumed read"
                    last && plain.read() != -1 -> "$length bytes when sized, more read"
                    else -> null
                }
            if (changed != null) throw ProviderException("$what changed while it was being read for upload ($changed); will be retried")
            plainDigest.update(inBuf, 0, n)
            limit = if (last) cipher.doFinal(inBuf, 0, n, outBuf, 0) else cipher.update(inBuf, 0, n, outBuf, 0)
            pos = 0
            cipherDigest.update(outBuf, 0, limit)
            done = last
        } catch (e: Exception) {
            if (failure == null) failure = e
            throw e
        }
    }

    private fun digestHex(digest: MessageDigest): String {
        check(complete) { "the encrypt pass of $what has not ended" }
        return HexFormat.of().formatHex(digest.digest())
    }
}
