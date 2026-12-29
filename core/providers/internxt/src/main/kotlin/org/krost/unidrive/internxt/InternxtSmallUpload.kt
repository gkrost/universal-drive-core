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
 * The small-file upload path (upload-cpu lane 2026-12-07, proposal 1).
 *
 * The staged path encrypts every file to `<tombstoneDir>/<hash>.enc`, PUTs it from there, and rewrites the resume sidecar
 * five times on the way (ENCRYPTING, PUT_PENDING after the encrypt, PUT_PENDING with the shard session, PUT_DONE,
 * FINISH_DONE), each an owner-only temp file, a DACL round trip on Windows, `force(true)` and a rename. All of that buys
 * resuming a crashed upload without re-reading and re-sending the file. For a small file that is not worth it: re-reading
 * and re-sending it costs less than the bookkeeping did on every upload. So a cold upload of a file up to
 * [SMALL_UPLOAD_MAX_BYTES] reads its source once and streams it, encrypted, straight into the presigned PUT:
 *
 * - The plaintext SHA-256 (the engine's `sentSha256`, gkrost/unidrive-cli#393, and the record's content fingerprint), the
 *   AES-256-CTR ciphertext and its SHA-256 (the finish's shard hash) come out of that one pass ([EncryptPassStream]).
 *   CTR keeps the length, so the Content-Length is the file size and is known before the first byte.
 * - No `.enc`, no staging-space check, no whole-file fingerprint pass before the upload.
 *
 * The sidecars, one by one:
 *
 * 1. ENCRYPTING (pins the index bytes before the `.enc` is written): dropped. There is no `.enc` to resume; a retry
 *    draws fresh index bytes.
 * 2. PUT_PENDING after the encrypt (pins the `.enc`'s size and hash): dropped, same reason.
 * 3. PUT_PENDING with the shard session (resumes a PUT to the same presigned URL): dropped. Every PUT attempt starts a
 *    session of its own: the attempt sends new ciphertext (fresh index bytes), so reusing the earlier attempt's URL could
 *    let a first PUT that landed late leave the shard holding ciphertext the finished index does not decrypt. An
 *    abandoned session is a start without a finish, which the staged path leaves behind as well (an expired URL, a
 *    missing-session recovery): the bridge never makes a file of it, and no Drive row names it.
 * 4. PUT_DONE (skips the re-PUT before a finish): dropped as a record, kept in memory: a finish that fails after its PUT
 *    landed is retried by the ladder without a second PUT, as before. Across calls a crash between PUT and finish sends
 *    the file again under new index bytes; the first object stays unfinished, as in 3.
 * 5. FINISH_DONE with the bucket entry id (archive#1203): KEPT, written once, through the same durable owner-only write.
 *    It is what makes the Drive create idempotent across attempts: a create whose answer was lost, or that failed after
 *    it committed, is retried with the same bucket entry, so its 409 is resolved by fileId equality (adopt), never by a
 *    content download or a conflict copy. Without it the retry would finish a second entry and could end in a second
 *    visible file when the compare cannot prove equality. Its durability stays because that is the contract: a power
 *    loss between finish and create must not lose it (the write's own failure is still tolerated, as #1203 decided).
 *    A resume of it needs no ciphertext ([finishedWithoutCiphertext]); the staged path's `.enc` check is bypassed for
 *    exactly that record shape.
 * 6. The keep_overwritten archive marker (#747 finding 4) is untouched: a replace that archives the prior file records
 *    it as before, on top of record 5.
 *
 * Key and IV: CTR must never encrypt two different plaintexts under one key and IV. The staged path guarantees it by
 * re-sending the pinned `.enc`, never re-encrypting under a pinned index. This path never pins: every PUT draws its own
 * index bytes (so its own file key and IV), and the body refuses to be written twice ([EncryptPassStream] is read once;
 * Ktor's OkHttp body is one-shot and the client does not re-send bodies, see UnidriveHttpClient). A retry re-reads the
 * source and re-encrypts under a new key; the index finished is the index of the PUT that landed.
 *
 * A source that changes size during the pass fails the attempt before the last ciphertext block is handed out, so the
 * server never holds a complete object of it, and no finish follows ([ProviderException], as the staged path).
 */

/**
 * The largest file the small-file path takes. 16 MiB: below it the per-file cost of staging and the sidecars (25-50 ms a
 * file, measured 2026-12-07) is the larger part of an upload's local cost, above it the per-MB cost of the payload is
 * (38 ms/MB, so 600 ms at 16 MiB), and a crash or a failed PUT costs a whole re-send, which the staged path saves for big
 * files. It stays far below the smallest multipart cutoff ([InternxtConfig.MIN_UPLOAD_CUTOFF_MB]), so a small file is
 * always one PUT. The bench decides whether it moves.
 */
internal const val SMALL_UPLOAD_MAX_BYTES: Long = 16L * 1024 * 1024

// The plaintext block of one encrypt step: the staged pass's 256 KiB, never more than the file.
private const val PASS_BLOCK_BYTES: Long = 256L * 1024

/**
 * True for the record the small-file path writes once its finish answered (sidecar 5 above): the bucket entry exists, so a
 * resume goes to the Drive create with [UploadTombstone.bridgeFileId] and needs no staged ciphertext (there never was
 * one). A staged upload above [SMALL_UPLOAD_MAX_BYTES] keeps the `.enc` check it always had.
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

/**
 * One small-file upload: [record] is the in-memory record of the call (bucket, parent, name, size, the replace target), never
 * written before the finish; [indexBytes] are the first PUT's index bytes; [sourceSha256] receives the plaintext SHA-256 of
 * the bytes that went up.
 */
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

    /** The bucket entry and the record written for it (sidecar 5; the caller's archive marker goes on top of it). */
    suspend fun entry(job: SmallUploadJob): Pair<BucketEntry, UploadTombstone> {
        val base = job.record
        var firstIndex: ByteArray? = job.indexBytes
        var landed: Landed? = null
        // The first PUT's source is opened before the ladder: a file that vanished fails at once with its own
        // NoSuchFileException, as on the staged path, instead of being retried like a broken connection.
        var firstInput: InputStream? = openSource(job)
        val entry =
            try {
                retry({
                    // A finish-409 whose reconcile found nothing: the attempt is exhausted. Forget the PUT; the one
                    // bounded recovery starts a new session and sends the file again under new index bytes.
                    landed = null
                }) {
                    val put =
                        landed ?: run {
                            // A session of the attempt's own, every time: the attempt sends new ciphertext (fresh index
                            // bytes), and a reuse of the earlier attempt's URL could let a first PUT that landed late
                            // leave the shard holding ciphertext the finished index does not decrypt.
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
        // Sidecar 5. As in the staged path (archive#1203): the commit is done and its id in hand; a write that fails must not
        // fail the upload, the record only serves a later attempt.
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

    // A file another process holds is retried by withLocalIoRetry; a vanished one fails with its own NoSuchFileException.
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
 * The ciphertext of [plain] ([length] bytes) under [cipher] (AES-CTR: as long as the plaintext), read once, the plaintext and
 * the ciphertext each hashed (SHA-256) exactly as they pass. The source must hold exactly [length] bytes: a shorter one fails
 * where it ends, a longer one fails before the last block is handed out (the end is probed first), so a body of a file that
 * changed size is never complete. The first failure is kept in [failure], for the caller to tell it from the transport's.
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

    /** Every ciphertext byte was handed out (and the source ended where it should). */
    val complete: Boolean get() = done && pos == limit

    /**
     * This stream, as a request body, once: a second write of the body (a replay) would encrypt the source again under the
     * same key and IV, and the source may have changed in between. Refused; the caller retries under a fresh key.
     */
    fun handOut(): InputStream {
        if (!handedOut.compareAndSet(false, true)) throw IOException("the encrypted body of $what is not written twice under one key")
        return this
    }

    /** Throws when a request that answered did not read the whole body (it cannot have stored this ciphertext). */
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
            // Before this block is handed out: a source that ends early, or holds more than it was sized with.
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
